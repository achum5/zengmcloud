# A TOOL, not part of the game: each run's cloth (hangall.py) as moves off
# his body as the game hangs it, turned back with each point to where he is
# as he is at rest - what gpu/men.ts turns with him again - and its normals.
import glob,json
import os,sys; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
from hang import *
from feats import feats
@njit(cache=True)
def carry(PB, RF, H, start, bone, weight, local, idx, Y, R4, T3):
	"""Rest place, turn (matrix) and move of each point idx at one pose."""
	dq = turns(PB, RF, H)
	for ii in range(len(idx)):
		i = idx[ii]
		y = np.zeros(3); R = np.zeros(4); D = np.zeros(4); b0 = bone[start[i]]
		for j in range(start[i], start[i + 1]):
			b = bone[j]; w = weight[j]
			al = local[j, 0] * PB[b, 0]; fw = local[j, 1] * PB[b, 1]; sd = local[j, 2] * PB[b, 1]
			for k in range(3): y[k] += w * (RF[b, k] + RF[b, 3 + k] * al + RF[b, 6 + k] * fw + RF[b, 9 + k] * sd) * H
			d = 0.0
			for k in range(4): d += dq[b, k] * dq[b0, k]
			sg = -w if d < 0 else w
			for k in range(4): R[k] += sg * dq[b, k]; D[k] += sg * dq[b, 4 + k]
		n = np.sqrt((R * R).sum()); R /= n; D /= n
		w, x, yy, z = R; dw, dx, dy, dz = D
		Y[ii] = y
		R4[ii, 0, 0] = 1 - 2 * (yy * yy + z * z); R4[ii, 0, 1] = 2 * (x * yy - w * z); R4[ii, 0, 2] = 2 * (x * z + w * yy)
		R4[ii, 1, 0] = 2 * (x * yy + w * z); R4[ii, 1, 1] = 1 - 2 * (x * x + z * z); R4[ii, 1, 2] = 2 * (yy * z - w * x)
		R4[ii, 2, 0] = 2 * (x * z - w * yy); R4[ii, 2, 1] = 2 * (yy * z + w * x); R4[ii, 2, 2] = 1 - 2 * (x * x + yy * yy)
		T3[ii, 0] = 2 * (w * dx - dw * x + (yy * dz - z * dy)); T3[ii, 1] = 2 * (w * dy - dw * yy + (z * dx - x * dz)); T3[ii, 2] = 2 * (w * dz - dw * z + (x * dy - yy * dx))
def svd(A,k=80,its=4):
	rng=np.random.default_rng(0); Q=A@rng.standard_normal((A.shape[1],k)).astype(np.float32)
	for _ in range(its): Q=np.linalg.qr(Q)[0]; Q=A@(A.T@Q)
	Q=np.linalg.qr(Q)[0]; U,S,Vt=np.linalg.svd(Q.T@A,full_matrices=False)
	return S,Vt
@njit(cache=True, parallel=True)
def lift(B, up, X, RF, H, start, bone, weight, local, tb, tl, pit, side, idx, T, out, nout):
	n = len(idx)
	for f in prange(len(B)):
		Y = np.zeros((n, 3)); R = np.zeros((n, 3, 3)); T3 = np.zeros((n, 3))
		carry(B[f], RF, H, start, bone, weight, local, idx, Y, R, T3)
		N = np.zeros((n, 3))
		for t in range(len(T)):
			a, b, c = T[t]
			u0 = X[f, b, 0] - X[f, a, 0]; u1 = X[f, b, 1] - X[f, a, 1]; u2 = X[f, b, 2] - X[f, a, 2]
			v0 = X[f, c, 0] - X[f, a, 0]; v1 = X[f, c, 1] - X[f, a, 1]; v2 = X[f, c, 2] - X[f, a, 2]
			n0 = u1 * v2 - u2 * v1; n1 = u2 * v0 - u0 * v2; n2 = u0 * v1 - u1 * v0
			for q in (a, b, c): N[q, 0] += n0; N[q, 1] += n1; N[q, 2] += n2
		for ii in range(n):
			i = idx[ii]
			p = np.zeros(3)
			for k in range(3): p[k] = R[ii, k, 0] * Y[ii, 0] + R[ii, k, 1] * Y[ii, 1] + R[ii, k, 2] * Y[ii, 2] + T3[ii, k]
			kp = pit[i] * up[f, side[i]]
			if kp > 0:
				t3 = np.zeros(3); tw = 0.0; PB = B[f]
				for j in range(start[i], start[i + 1]):
					b = tb[j]; w = weight[j]
					la = tl[j, 0] * PB[b, 0] * H; lf = tl[j, 1] * PB[b, 1] * H; ls = tl[j, 2] * PB[b, 1] * H
					for k in range(3): t3[k] += w * (PB[b, 2 + k] + PB[b, 5 + k] * la + PB[b, 8 + k] * lf + PB[b, 11 + k] * ls)
					tw += w
				for k in range(3): p[k] += (t3[k] / tw - p[k]) * kp
			l = np.sqrt(N[ii, 0] ** 2 + N[ii, 1] ** 2 + N[ii, 2] ** 2) + 1e-12
			for k in range(3):
				s = 0.0; q = 0.0
				for c in range(3):
					s += R[ii, c, k] * (X[f, ii, c] - p[c]); q += R[ii, c, k] * N[ii, c] / l
				out[f, ii, k] = s / H; nout[f, ii, k] = q
# (Each run by a number, the same run mirrored the next: hung/<tape>_r<run>.npz.)
def RUN(f):
	tape,r=os.path.basename(f)[:-4].split('_r'); return 1000*int(tape)+int(r)
def ups(B, m): return np.array([raised(b, m.RF, m.BI) for b in B])
# (The man all of it is learned on, as tall as the tapes have him - feet: read
# off them, never written here. Players' limbs made longer, he was 7% taller by
# this measure than the number that was, and all his cloth learned that much
# too big: his jersey stood up off his shoulders. In the game each is so much
# of his own height.)
TALL=json.load(open(LAB+'/tape0.json'))['H']
def load(part=lambda k: True):
	w=Wearer(TALL); m=w.m; H=w.H; tb,tl=trunk_local(m); pit,side=pits(m)
	fs=sorted(glob.glob(LAB+'/hung/*.npz')); fs=[f for k,f in enumerate(fs) if part(k)]
	D=[np.load(f) for f in fs]
	F=np.concatenate([feats(d['bones'],d['head'],H)[::2] for d in D]); B=np.concatenate([d['bones'][::2] for d in D])
	run=np.repeat([RUN(f) for f in fs],90); up=ups(B,m)
	O={}
	for g,G in w.g.items():
		X=np.concatenate([d[g] for d in D]); out=np.zeros(X.shape,np.float32); no=np.zeros(X.shape,np.float32)
		lift(B,up,X.astype(np.float64),m.RF,H,m.start,m.bone,m.w,m.local,tb,tl,pit,side,G.gi,G.T,out,no)
		u=np.zeros(G.n,bool); u[G.T]=True; out[:,~u]=0; O[g]=(out,no,u)
	return w,F,B,run,O
