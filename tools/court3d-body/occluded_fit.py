# A TOOL, not part of the game: the card's quick reckoning of his own shade
# on him (meshOcclude.ts occludedAt, gpu/men.ts VERT - written out again
# here, in numpy) set against the rays' (occluded.py), and its few numbers
# fitted to them.
#
#   python3 tools/court3d-body/occluded_fit.py poses.json truth.npz [fit]
#
# Prints how near it comes (the correlation and the mean miss of each of
# its two answers, over every point of every pose), and with `fit` the
# numbers that bring it nearest.
import json
import math
import os
import sys

import numpy as np

SRC, TRUTH = sys.argv[1], sys.argv[2]
FIT = len(sys.argv) > 3 and sys.argv[3] == "fit"
D = json.load(open(SRC))
Z = np.load(TRUTH)
NB = D["nBare"]
TRIS = np.array(D["tris"], np.int64).reshape(-1, 3)
MASK = np.array(D["mask"], np.int64)
NP = int(Z["n"])
# How wide the lights over him are taken to be (degrees round the key
# light's way: the same as occluded.py cast its rays with).
KEY_SPREAD = math.radians(float(os.environ.get("KEY_SPREAD", "36")))

# The numbers (meshOcclude.ts OCCLUDE has the same, by these names): for the
# light from all round - how much a part takes for the angle it fills (to
# the power pN: 2 there, not fitted), how far round the point's horizon it
# still counts; for the lights over him - how much, how much wider than a
# ball a part is taken to be, and how wide the lights are.
PARAMS = {"gN": 0.685, "pN": 2.0, "hN": 1.04, "gK": 0.69, "wK": 0.88, "spread": KEY_SPREAD}


def model(P, N, K, caps, mask, q):
	"""-> (so much of the light all round taken, so much of the key's)."""
	keepN = np.ones(len(P))
	keepK = np.ones(len(P))
	for k, c in enumerate(caps):
		A, rA, B, rB = c[0:3], c[3], c[4:7], c[7]
		ba = B - A
		c2 = max(ba.dot(ba), 1e-6)
		pa = P - A
		e = pa @ ba
		h = np.clip(e / c2, 0, 1)
		ctr = A + h[:, None] * ba
		r = rA + (rB - rA) * h
		d = ctr - P
		l = np.maximum(np.linalg.norm(d, axis=1), 1e-6)
		x = np.minimum(1, r / l)
		cosN = (N * d).sum(1) / l
		occ = q["gN"] * x ** q["pN"] * np.clip((cosN + q["hN"] * x) / (1 + q["hN"] * x), 0, 1)
		occ = np.clip(occ, 0, 1)
		own = ((mask >> k) & 1) == 1
		occ[own] = 0
		keepN *= 1 - occ
		# The lights over him: the part where it comes nearest the way to
		# them.
		b = float(ba @ K)
		d0 = pa @ K
		den = c2 - b * b
		s = np.clip((e - b * d0) / den, 0, 1) if den > 1e-6 else h
		t = s * b - d0
		s = np.where(t < 0, h, s)
		ctr = A + s[:, None] * ba
		r = rA + (rB - rA) * s
		d = ctr - P
		l = np.maximum(np.linalg.norm(d, axis=1), 1e-6)
		# (The angle it fills, and the lights' disc, by their cosines: no
		# trigonometry on the card.)
		x = np.minimum(1, r * q["wK"] / l)
		ca = np.sqrt(1 - x * x)
		ct = (d @ K) / l
		cs, ss = math.cos(q["spread"]), math.sin(q["spread"])
		u = np.clip((ca * cs + x * ss - ct) / (2 * x * ss + 1e-6), 0, 1)
		f = 1 - u * u * (3 - 2 * u)
		full = np.minimum(1, (1 - ca) / (1 - cs))
		ok = np.clip(q["gK"] * full * f, 0, 1)
		ok[own] = 0
		keepK *= 1 - ok
	return 1 - keepN, 1 - keepK


def load():
	rows = []
	for pi in range(NP):
		pose = D["poses"][pi]
		P = np.array(pose["P"]).reshape(-1, 3)[:NB]
		caps = np.array(pose["caps"]).reshape(-1, 8)
		# (Not the top of his neck, up inside his head: never seen.)
		seen = np.linalg.norm(P - np.array(pose["head"]), axis=1) > pose["headR"] * 1.02
		rows.append((P, Z[f"N{pi}"].astype(float), Z[f"K{pi}"].astype(float), caps, Z[f"ao_far{pi}"], Z[f"vk_far{pi}"], Z[f"ao_near{pi}"], Z[f"vk_near{pi}"], seen))
	return rows


ROWS = load()


def score(q, show=False):
	a_m, a_t, k_m, k_t = [], [], [], []
	for P, N, K, caps, ao, vk, _, _, seen in ROWS:
		mN, mK = model(P, N, K, caps, MASK, q)
		a_m.append(mN[seen])
		a_t.append(ao[seen])
		# (Only where the key lights it at all.)
		lit = (N @ K > 0.05) & seen
		k_m.append(mK[lit])
		k_t.append(vk[lit])
	a_m, a_t, k_m, k_t = map(np.concatenate, (a_m, a_t, k_m, k_t))
	ea = np.abs(a_m - a_t).mean()
	ek = np.abs(k_m - k_t).mean()
	if show:
		print(f"all round: r {np.corrcoef(a_m, a_t)[0, 1]:.3f}  mean miss {ea:.4f}  (truth mean {a_t.mean():.3f}, ours {a_m.mean():.3f}; none at all would miss {a_t.mean():.4f})")
		print(f"key      : r {np.corrcoef(k_m, k_t)[0, 1]:.3f}  mean miss {ek:.4f}  (truth mean {k_t.mean():.3f}, ours {k_m.mean():.3f}; none at all would miss {k_t.mean():.4f})")
	return ((a_m - a_t) ** 2).mean(), ((k_m - k_t) ** 2).mean()


if __name__ == "__main__":
	score(PARAMS, True)
	if FIT:
		from scipy.optimize import minimize

		keysN = ["gN", "hN"]
		keysK = ["gK", "wK"]

		def fN(v):
			q = dict(PARAMS, **dict(zip(keysN, v)))
			return score(q)[0]

		def fK(v):
			q = dict(PARAMS, **dict(zip(keysK, v)))
			return score(q)[1]

		rN = minimize(fN, [PARAMS[k] for k in keysN], method="Nelder-Mead", options={"xatol": 0.01, "fatol": 1e-6, "maxiter": 120})
		rK = minimize(fK, [PARAMS[k] for k in keysK], method="Nelder-Mead", options={"xatol": 0.01, "fatol": 1e-6, "maxiter": 120})
		best = dict(PARAMS, **dict(zip(keysN, rN.x)), **dict(zip(keysK, rK.x)))
		print({k: round(float(v), 3) for k, v in best.items()})
		score(best, True)
