# A TOOL, not part of the game: the players' body as baked (bake.py, with
# what shoes.py and clothes put on it) read back - each point where it is
# at rest, the pieces that hold it and where in each, its faces and what
# each is. Heights throughout (his height 1), his own frame: f forward, s
# his left, u up from the floor.
import base64
import json
import re

import numpy as np


def _uncomma(t):
	return re.sub(r",(\s*[\]}])", r"\1", t)


def frame(h, t, foot=False):
	a = t - h
	a = a / np.linalg.norm(a)
	f = np.array([0, 0, 1.0]) if foot else np.array([1.0, 0, 0])
	f = f - a * f.dot(a)
	f = f / np.linalg.norm(f)
	return h, a, f, np.cross(a, f)


def frames(J):
	FR = {}
	for n in ("pelvis", "spine1", "spine2", "spine3", "spine4", "chest"):
		FR[n] = frame(J["pelvis"], J["chest"])
	for n in ("neck1", "neck2", "head"):
		FR[n] = frame(J["chest"], J["head"])
	for s in "RL":
		FR["shoulder" + s] = frame(J["shoulder" + s], J["elbow" + s])
		FR["upper" + s] = frame(J["shoulder" + s], J["elbow" + s])
		FR["fore" + s] = frame(J["elbow" + s], J["wrist" + s])
		ha = J["handTip" + s] - J["wrist" + s]
		ha = ha / np.linalg.norm(ha)
		hf = J["palm" + s] - J["wrist" + s]
		hf = hf - ha * hf.dot(ha)
		hf /= np.linalg.norm(hf)
		FR["hand" + s] = (J["wrist" + s], ha, hf, np.cross(ha, hf))
		FR["thigh" + s] = frame(J["hip" + s], J["knee" + s])
		FR["shin" + s] = frame(J["knee" + s], J["ankle" + s])
		FR["foot" + s] = frame(J["ankle" + s], J["toe" + s], True)
	return FR


class Body:
	def __init__(self, data_path):
		meta = open(data_path.replace(".data.ts", ".meta.ts")).read()
		data = open(data_path).read()
		self.meta_text = meta
		self.BONES = json.loads(_uncomma(re.search(r"bones: (\[.*?\]),\s*kinds", meta, re.S).group(1)))
		self.KINDS = json.loads(_uncomma(re.search(r"kinds: (\[.*?\]),\s*joints", meta, re.S).group(1)))
		jt = re.search(r"joints: (\{.*?\}),\s*localStep", meta, re.S).group(1)
		self.J = {k: np.array(v, float) for k, v in json.loads(_uncomma(re.sub(r"(\w+):", r'"\1":', jt))).items()}
		self.STEP = float(re.search(r"localStep: ([\d.e-]+)", meta).group(1))

		def field(name, dtype):
			m = re.search(name + r':\s*"([^"]*)"', data)
			return np.frombuffer(base64.b64decode(m.group(1)), dtype) if m else None

		self.counts = field("counts", np.uint8).astype(np.int64)
		self.bone = field("bone", np.uint8)
		self.weight = field("weight", np.uint8)
		self.local = field("local", np.int16).reshape(-1, 3)
		self.tris = field("tris", np.uint16).reshape(-1, 3).astype(np.int64)
		self.kind = field("kind", np.uint8)
		self.arm = field("arm", np.uint8)
		self.face = field("face", np.int16).reshape(-1, 4)
		w = field("wear", np.uint8)
		self.wear = w if w is not None else np.zeros(len(self.tris), np.uint8)
		self.start = np.concatenate([[0], np.cumsum(self.counts)])
		self.N = len(self.counts)
		self.FR = frames(self.J)
		self.P = np.zeros((self.N, 3))
		for i in range(self.N):
			s0, s1 = self.start[i], self.start[i + 1]
			ws = self.weight[s0:s1].astype(float)
			ps = [self.at_rest(self.bone[j], self.local[j] * self.STEP) for j in range(s0, s1)]
			self.P[i] = np.average(ps, axis=0, weights=ws if ws.sum() > 0 else None)
		self.kind_name = [self.KINDS[k] for k in self.kind]

	def at_rest(self, b, l):
		h, a, f, s = self.FR[self.BONES[b]]
		return h + a * l[0] + f * l[1] + s * l[2]

	def local_of(self, b, p):
		h, a, f, s = self.FR[self.BONES[b]]
		d = p - h
		return np.array([d.dot(a), d.dot(f), d.dot(s)])

	def rows(self, i):
		"""Point i's pieces: [(bone, weight 0-1)]."""
		s0, s1 = self.start[i], self.start[i + 1]
		ws = self.weight[s0:s1].astype(float)
		ws = ws / max(ws.sum(), 1e-9)
		return [(int(self.bone[j]), float(w)) for j, w in zip(range(s0, s1), ws)]
