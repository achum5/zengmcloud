# A TOOL, not part of the game: his body as the game has it - its faces as
# baked (bodyMesh.data.ts), its points held as they are once it is loaded
# (bones.test.ts: his trunk as deep as a man's, his collarbones) - posed as
# the game poses it (gpu/men.ts), for his jersey and his shorts to be
# hung on as cloth (hang.py) and learned from (see build.sh).
import json, os, sys
import numpy as np
from numba import njit, prange
ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../.."))
# (Where all that is made on the way is kept.)
LAB = os.environ.get("CLOTH_LAB", "/tmp/court3d-cloth")
sys.path.insert(0, ROOT + "/tools/court3d-body")
import rest
DATA = os.environ.get("DATA", ROOT + "/src/ui/views/LiveGame/court3d/bodyMesh.data.ts")

PJ = LAB + "/pit.json"
class Man:
	def __init__(s, data=DATA):
		B = s.B = rest.Body(data)
		s.N = B.N
		s.tris = B.tris
		s.kn = np.array(B.kind_name)
		s.garb = np.where((B.face[:, 1] == 0) & (B.face[:, 0] >= 128), B.face[:, 0] // 8, -1)
		s.wear = B.wear
		s.cover = B.face[:, 2] / 1e5
		G = json.load(open(PJ))
		s.BONES = G["bones"]
		s.BI = {n: i for i, n in enumerate(s.BONES)}
		s.RF = np.array(G["rest"], float)
		# (Its points among the game's, which has his hands in finer: his
		# uniform's after all of his body's - see pits.)
		b0 = int(np.where(s.garb >= 0)[0][0])
		at = np.arange(s.N)
		at[b0:] += G["first"] - b0
		n = np.array(G["counts"])
		from_ = np.concatenate([[0], np.cumsum(n)])
		s.start = np.concatenate([[0], np.cumsum(n[at])]).astype(np.int64)
		j = np.concatenate([np.arange(from_[i], from_[i + 1]) for i in at])
		s.bone = np.array(G["bone"], np.int64)[j]
		w = np.array(G["weight"], float)[j]
		s.w = w / np.repeat(np.add.reduceat(w, s.start[:-1]), n[at])
		s.local = np.array(G["local"], float).reshape(-1, 3)[j]
		R = s.RF[s.bone]
		each = R[:, :3] + R[:, 3:6] * s.local[:, :1] + R[:, 6:9] * s.local[:, 1:2] + R[:, 9:] * s.local[:, 2:]
		s.P = np.add.reduceat(each * s.w[:, None], s.start[:-1])
		# (Where each was baked: two that were one there are one.)
		s.baked = B.P

def tape(path):
	j = json.load(open(path + ".json"))
	D = np.fromfile(path + ".f32", np.float32).reshape(j["n"], j["W"]).astype(np.float64)
	head = D[:, :8]  # t pid anim phase x y z yaw
	bones = D[:, 8:].reshape(j["n"], j["NB"], 14)
	return j, head, bones

@njit(cache=True)
def turns(PB, RF, H):
	n = PB.shape[0]
	dq = np.zeros((n, 8))
	for i in range(n):
		Ph = PB[i, 2:5]; Pa = PB[i, 5:8]; Pf = PB[i, 8:11]; Ps = PB[i, 11:14]
		Rh = RF[i, 0:3]; Ra = RF[i, 3:6]; Rf = RF[i, 6:9]; Rs = RF[i, 9:12]
		m = np.zeros((3, 3))
		for r in range(3):
			for c in range(3):
				m[r, c] = Pa[r] * Ra[c] + Pf[r] * Rf[c] + Ps[r] * Rs[c]
		tr = m[0, 0] + m[1, 1] + m[2, 2]
		if tr > 0:
			k = 0.5 / np.sqrt(tr + 1); w = 0.25 / k; x = (m[2, 1] - m[1, 2]) * k; y = (m[0, 2] - m[2, 0]) * k; z = (m[1, 0] - m[0, 1]) * k
		elif m[0, 0] > m[1, 1] and m[0, 0] > m[2, 2]:
			k = 2 * np.sqrt(1 + m[0, 0] - m[1, 1] - m[2, 2]); w = (m[2, 1] - m[1, 2]) / k; x = 0.25 * k; y = (m[0, 1] + m[1, 0]) / k; z = (m[0, 2] + m[2, 0]) / k
		elif m[1, 1] > m[2, 2]:
			k = 2 * np.sqrt(1 + m[1, 1] - m[0, 0] - m[2, 2]); w = (m[0, 2] - m[2, 0]) / k; x = (m[0, 1] + m[1, 0]) / k; y = 0.25 * k; z = (m[1, 2] + m[2, 1]) / k
		else:
			k = 2 * np.sqrt(1 + m[2, 2] - m[0, 0] - m[1, 1]); w = (m[1, 0] - m[0, 1]) / k; x = (m[0, 2] + m[2, 0]) / k; y = (m[1, 2] + m[2, 1]) / k; z = 0.25 * k
		ql = np.sqrt(w * w + x * x + y * y + z * z)
		w /= ql; x /= ql; y /= ql; z /= ql
		hx, hy, hz = Rh[0] * H, Rh[1] * H, Rh[2] * H
		tx = Ph[0] - (m[0, 0] * hx + m[0, 1] * hy + m[0, 2] * hz)
		ty = Ph[1] - (m[1, 0] * hx + m[1, 1] * hy + m[1, 2] * hz)
		tz = Ph[2] - (m[2, 0] * hx + m[2, 1] * hy + m[2, 2] * hz)
		dq[i] = (w, x, y, z, -0.5 * (tx * x + ty * y + tz * z), 0.5 * (w * tx + (ty * z - tz * y)), 0.5 * (w * ty + (tz * x - tx * z)), 0.5 * (w * tz + (tx * y - ty * x)))
	return dq

@njit(cache=True)
def skin(PB, RF, H, start, bone, weight, local, out, Q):
	"""Each point posed (his frame, feet); Q the turn that carried it."""
	dq = turns(PB, RF, H)
	for i in range(len(start) - 1):
		y = np.zeros(3); R = np.zeros(4); D = np.zeros(4)
		b0 = bone[start[i]]
		for j in range(start[i], start[i + 1]):
			b = bone[j]; w = weight[j]
			al = local[j, 0] * PB[b, 0]; fw = local[j, 1] * PB[b, 1]; sd = local[j, 2] * PB[b, 1]
			for k in range(3):
				y[k] += w * (RF[b, k] + RF[b, 3 + k] * al + RF[b, 6 + k] * fw + RF[b, 9 + k] * sd) * H
			d = 0.0
			for k in range(4): d += dq[b, k] * dq[b0, k]
			sg = -w if d < 0 else w
			for k in range(4):
				R[k] += sg * dq[b, k]; D[k] += sg * dq[b, 4 + k]
		n = np.sqrt((R * R).sum()); R /= n; D /= n
		rw, rx, ry, rz = R; dw, dx, dy, dz = D
		cx = ry * y[2] - rz * y[1] + rw * y[0]; cy = rz * y[0] - rx * y[2] + rw * y[1]; cz = rx * y[1] - ry * y[0] + rw * y[2]
		out[i, 0] = y[0] + 2 * (ry * cz - rz * cy) + 2 * (rw * dx - dw * rx + (ry * dz - rz * dy))
		out[i, 1] = y[1] + 2 * (rz * cx - rx * cz) + 2 * (rw * dy - dw * ry + (rz * dx - rx * dz))
		out[i, 2] = y[2] + 2 * (rx * cy - ry * cx) + 2 * (rw * dz - dw * rz + (rx * dy - ry * dx))
		Q[i] = R
	return out

def pits(m):
	"""How much each point stays with his trunk under a raised arm, and whose."""
	j = json.load(open(PJ)); f = j["first"]
	b0 = int(np.where(m.garb >= 0)[0][0])
	pit = np.array(j["pit"]); sd = np.array(j["side"])
	extra = f - b0
	p = np.zeros(m.N); s = np.zeros(m.N, np.int64)
	p[b0:] = pit[f:f + m.N - b0]; s[b0:] = sd[f:f + m.N - b0]
	# (The body's own points before his hands' are where they were.)
	p[:b0] = pit[:b0]; s[:b0] = sd[:b0]
	return p, s

def raised(PB, RF, BI):
	hung = np.arccos(-RF[BI["upperR"], 3:6] @ RF[BI["chest"], 3:6])
	out = []
	for s in "RL":
		d = np.arccos(np.clip(-PB[BI["upper" + s], 5:8] @ PB[BI["chest"], 5:8], -1, 1)) - hung
		t = np.clip(d / np.radians(80), 0, 1)
		out.append(t * t * (3 - 2 * t))
	return np.array(out)

def trunk_local(m):
	"""Each hold's place in the frame that carries it with his trunk alone."""
	TR = ("pelvis", "spine1", "spine2", "spine3", "spine4", "chest")
	own = np.array([n in TR for n in m.BONES])
	C = m.BI["chest"]; C0 = m.RF[C]
	bone = np.where(own[m.bone], m.bone, C)
	loc = m.local.copy()
	for j in np.where(~own[m.bone])[0]:
		R = m.RF[m.bone[j]]; l = m.local[j]
		p = R[:3] + R[3:6] * l[0] + R[6:9] * l[1] + R[9:12] * l[2] - C0[:3]
		loc[j] = (p @ C0[3:6], p @ C0[6:9], p @ C0[9:12])
	return bone, loc

@njit(cache=True)
def keep_pits(PB, H, start, tb, tl, weight, pit, side, up, out):
	for i in range(len(start) - 1):
		k = pit[i] * up[side[i]]
		if k <= 0: continue
		T0 = 0.0; T1 = 0.0; T2 = 0.0; tw = 0.0
		for j in range(start[i], start[i + 1]):
			b = tb[j]; w = weight[j]
			la = tl[j, 0] * PB[b, 0] * H; lf = tl[j, 1] * PB[b, 1] * H; ls = tl[j, 2] * PB[b, 1] * H
			T0 += w * (PB[b, 2] + PB[b, 5] * la + PB[b, 8] * lf + PB[b, 11] * ls)
			T1 += w * (PB[b, 3] + PB[b, 6] * la + PB[b, 9] * lf + PB[b, 12] * ls)
			T2 += w * (PB[b, 4] + PB[b, 7] * la + PB[b, 10] * lf + PB[b, 13] * ls)
			tw += w
		out[i, 0] += (T0 / tw - out[i, 0]) * k; out[i, 1] += (T1 / tw - out[i, 1]) * k; out[i, 2] += (T2 / tw - out[i, 2]) * k

class Posed:
	"""The body posed as the game does (uniform included)."""
	def __init__(s, m, H):
		s.m, s.H = m, H
		s.pit, s.side = pits(m)
		s.tb, s.tl = trunk_local(m)
	def __call__(s, PB):
		m = s.m
		o = np.zeros((m.N, 3)); q = np.zeros((m.N, 4))
		skin(PB, m.RF, s.H, m.start, m.bone, m.w, m.local, o, q)
		keep_pits(PB, s.H, m.start, s.tb, s.tl, m.w, s.pit, s.side, raised(PB, m.RF, m.BI), o)
		return o, q
