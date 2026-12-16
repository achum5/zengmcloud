# A TOOL, not part of the game: what of him can be seen past what he wears
# - for the bakes that let go of (do not draw) his skin under a garment
# (streetwear.py, staffwear.py). Run with Blender's Python (pip bpy) for
# its BVH trees.
#
# What is far enough in under a garment from its open edges (each bake's
# UNDER_IN) is let go - so none of him comes through it as he moves - but
# only where nothing can see it. Where a collar, a cuff or a hem stands off
# him, he is seen in under it, as far in as that gap lets an eye: a face of
# him let go there is a hole, its edge the edges of his skin's faces - a
# row of teeth along his collar, the inside of his shirt's back through
# them (2026-12-16). So a face of him is seen if from any point of it
# (its middle, and toward each corner) there is a way out - this far up
# from it at least (SEEN_EL), and no gap narrower than SEEN_GAP - that
# nothing in the way stops: not the garment, nor what else he has on, nor
# himself - in any of the outfits it is worn in (each a tree of what is in
# the way). (Only in under it, all of it: what of him comes out through it
# is let go however it is seen - the garment is there in its place.)
#
# And seen from no lower than LOW under level, as he stands: no eye looks
# up under a shirt's hem from the floor, nor up a sleeve along his arm
# (what of him is seen only so is under the cloth all the way - drawn, an
# elbow bending in it came out through it).
#
# Heights throughout (his height 1), his own frame (see clothkit.py).
import math

import numpy as np
from mathutils import Vector
from mathutils.bvhtree import BVHTree

# (No way out flatter than this along his skin: seen only edge on, a face
# shows as nothing - radians.)
SEEN_EL = math.radians(5.0)
# (How many ways out from each point, even over the sky above it.)
SEEN_WAYS = 160
# (A gap narrower than this, heights - a twentieth of an inch - shows
# nothing through it.)
SEEN_GAP = 0.0006
# (How far down at most, of the way out: 20 degrees under level.)
LOW = -0.35
# (Off his skin this far, heights, before looking; and looking this far.)
EPS = 0.0002
REACH = 2.0


def ways(n=SEEN_WAYS, el=SEEN_EL):
	"""n ways out over the sky round +z, as many to each part of it, none
	lower than el."""
	i = np.arange(n) + 0.5
	z = 1 - (i / n) * (1 - math.sin(el))
	r = np.sqrt(1 - z * z)
	ph = i * math.pi * (3 - math.sqrt(5))
	return np.stack([r * np.cos(ph), r * np.sin(ph), z], 1)


WAYS = ways()


def tree(parts):
	"""One BVH tree of every (points, faces) in parts: what is in the way."""
	P, T, at = [], [], 0
	for V, F in parts:
		if len(F) == 0:
			continue
		used = np.unique(F)
		remap = -np.ones(len(V), np.int64)
		remap[used] = np.arange(len(used)) + at
		P.append(V[used])
		T.append(remap[F])
		at += len(used)
	P = np.concatenate(P)
	T = np.concatenate(T)
	return BVHTree.FromPolygons([tuple(p) for p in P], [tuple(int(x) for x in t) for t in T])


def _out(tr, o, d):
	return tr.ray_cast(o, d, REACH)[0] is None


def _under(cloth, p):
	hit = cloth.find_nearest(Vector(p))
	return hit[0] is not None and (Vector(p) - hit[0]).dot(hit[1]) < 0


def seen(trees, P, tris, cloth):
	"""Which of tris (faces of points P), in under the garment (cloth: its
	tree alone, its faces' way out), can be seen past what is in any one of
	trees (an outfit's each)."""
	out = np.zeros(len(tris), bool)
	for k, t in enumerate(tris):
		A, B, C = P[t[0]], P[t[1]], P[t[2]]
		n = np.cross(B - A, C - A)
		ln = np.linalg.norm(n)
		if ln < 1e-12:
			continue
		n /= ln
		c = (A + B + C) / 3
		e1 = B - A
		e1 /= max(np.linalg.norm(e1), 1e-12)
		e2 = np.cross(n, e1)
		D = WAYS @ np.stack([e1, e2, n])
		D = D[D[:, 2] >= LOW]
		at = (c, 0.4 * c + 0.6 * A, 0.4 * c + 0.6 * B, 0.4 * c + 0.6 * C)
		if not len(D) or not all(_under(cloth, q) for q in (A, B, C, c)):
			continue
		out[k] = any(_seen_from(tr, s + n * EPS, n, D) for tr in trees for s in at)
	return out


def _seen_from(tr, o, n, D):
	ov = Vector(o)
	for d in D:
		dv = Vector(d)
		if not _out(tr, ov, dv):
			continue
		# (And as wide as SEEN_GAP: the same way out from beside it, off
		# his skin and either side.)
		a = n - (n @ d) * d
		a /= max(np.linalg.norm(a), 1e-12)
		b = np.cross(d, a)
		o2 = o + a * SEEN_GAP
		if all(_out(tr, Vector(q), dv) for q in (o2, o2 + b * SEEN_GAP, o2 - b * SEEN_GAP)):
			return True
	return False
