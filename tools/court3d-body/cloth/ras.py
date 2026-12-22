# A TOOL, not part of the game: triangles drawn, for a look at the cloth as
# it is hung and as it is learned (see show.py), and normals.
import numpy as np
from numba import njit
@njit(cache=True)
def raster(X, Y, Z, T, W, Hh):
	"""Nearest (greatest Z) triangle at each pixel; which way it faces."""
	zb = np.full((Hh, W), -1e9); ib = np.full((Hh, W), -1, np.int32); fb = np.zeros((Hh, W), np.int8)
	bu = np.zeros((Hh, W, 2), np.float32)
	for t in range(len(T)):
		a, b, c = T[t]
		x0, y0, x1, y1, x2, y2 = X[a], Y[a], X[b], Y[b], X[c], Y[c]
		den = (y1 - y2) * (x0 - x2) + (x2 - x1) * (y0 - y2)
		if abs(den) < 1e-12: continue
		lx = max(0, int(np.floor(min(x0, x1, x2)))); hx = min(W - 1, int(np.ceil(max(x0, x1, x2))))
		ly = max(0, int(np.floor(min(y0, y1, y2)))); hy = min(Hh - 1, int(np.ceil(max(y0, y1, y2))))
		for py in range(ly, hy + 1):
			for px in range(lx, hx + 1):
				l0 = ((y1 - y2) * (px - x2) + (x2 - x1) * (py - y2)) / den
				l1 = ((y2 - y0) * (px - x2) + (x0 - x2) * (py - y2)) / den
				l2 = 1 - l0 - l1
				if l0 < 0 or l1 < 0 or l2 < 0: continue
				z = l0 * Z[a] + l1 * Z[b] + l2 * Z[c]
				if z > zb[py, px]:
					zb[py, px] = z; ib[py, px] = t; fb[py, px] = 1 if den > 0 else -1; bu[py, px, 0] = l0; bu[py, px, 1] = l1
	return zb, ib, fb, bu

def normals(V, T):
	n = np.cross(V[T[:, 1]] - V[T[:, 0]], V[T[:, 2]] - V[T[:, 0]])
	N = np.zeros_like(V)
	for k in range(3): np.add.at(N, T[:, k], n)
	return N / np.maximum(np.linalg.norm(N, axis=1), 1e-12)[:, None]

def view(V, yaw, pitch=0.12):
	"""Seen from yaw round him (0 his front, + his left): x right, y down, z toward."""
	f = np.array([np.cos(yaw) * np.cos(pitch), np.sin(yaw) * np.cos(pitch), np.sin(pitch)])
	r = np.array([-np.sin(yaw), np.cos(yaw), 0])
	u = np.cross(f, r)
	# his left is +y: seen from the front his left is on our right
	return V @ r, -(V @ u), V @ f, (r, u, f)

def shot(V, T, col, yaw, W=300, Hh=400, w=2.6, at=None, N=None, bg=(138, 143, 152), pitch=0.12):
	x, y, z, (r, u, f) = view(V, yaw, pitch)
	at = V.mean(0) if at is None else np.asarray(at)
	ax, ay = at @ r, -(at @ u)
	k = W / w
	zb, ib, fb, bu = raster((x - ax) * k + W / 2, (y - ay) * k + Hh / 2, z, T, W, Hh)
	N = normals(V, T) if N is None else N
	img = np.zeros((Hh, W, 3)) + np.array(bg)
	m = ib >= 0
	t = T[ib[m]]; l0 = bu[m][:, 0]; l1 = bu[m][:, 1]; l2 = 1 - l0 - l1
	n = N[t[:, 0]] * l0[:, None] + N[t[:, 1]] * l1[:, None] + N[t[:, 2]] * l2[:, None]
	n /= np.maximum(np.linalg.norm(n, axis=1), 1e-9)[:, None]
	L = np.array([0.25, 0, 0.9]); L = f * 0.45 + r * -0.35 + np.array([0, 0, 0.82]); L /= np.linalg.norm(L)
	back = (n @ f) < 0
	n[back] *= -1
	d = np.clip(n @ L, 0, 1)
	s = 0.42 + 0.62 * d
	c = np.asarray(col, float)[ib[m]] * s[:, None]
	c[back] *= 0.55
	img[m] = np.clip(c, 0, 255)
	return img.astype(np.uint8), ib, fb, back
