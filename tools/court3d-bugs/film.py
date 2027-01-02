# REAL MEN THROUGH THE SAME DETECTORS: joints read off NBA film (data5.pkl, in
# the project files: threads/learned-movement/reading, see its README.md), a
# stretch of one man at a time, looked at just as ours are - so a detector that
# flags what real men do shows itself. Writes what real men "do wrong" a man a
# minute into real.json (see bugs.py).
#
#   python3 film.py data5.pkl [detector ...]
import json
import os
import pickle
import sys
import warnings

import numpy as np

from detect import BUGS
from part import HZ

warnings.simplefilter("ignore", RuntimeWarning)

NAMES = "lsho rsho lelb relb lwri rwri lhip rhip lkne rkne lank rank ltoe rtoe lheel rheel neck head lhand rhand nose".split()
IX = {k: i for i, k in enumerate(NAMES)}
OURS = dict(
    shoulderL="lsho", shoulderR="rsho", elbowL="lelb", elbowR="relb", wristL="lwri", wristR="rwri", handL="lhand", handR="rhand",
    hipL="lhip", hipR="rhip", kneeL="lkne", kneeR="rkne", ankleL="lank", ankleR="rank", toeL="ltoe", toeR="rtoe", head="head",
)
JOINTS = ["pelvis", "chest", "head", "shoulderL", "shoulderR", "elbowL", "elbowR", "wristL", "wristR", "handL", "handR",
          "hipL", "hipR", "kneeL", "kneeR", "ankleL", "ankleR", "toeL", "toeR"]


class Man:
    """One filmed man's stretch, as detect.py reads a Part."""

    def __init__(self, d):
        X = d["X"].astype(float)
        n0 = len(X)
        t = np.arange(0, n0 - 1 + 1e-9, 0.5)
        lo = np.minimum(t.astype(int), n0 - 2)
        u = (t - lo)[:, None, None]
        # (Through four points, not straight: a corner at every other frame
        # would read as a jerk.)
        p = lambda k: X[np.clip(lo + k, 0, n0 - 1)]
        a, b, c, e = p(-1), p(0), p(1), p(2)
        X = 0.5 * (2 * b + (c - a) * u + (2 * a - 5 * b + 4 * c - e) * u**2 + (3 * b - a - 3 * c + e) * u**3)
        n = self.n = len(X)
        J = np.zeros((n, 1, len(JOINTS), 3))
        for i, k in enumerate(JOINTS):
            if k in OURS:
                J[:, 0, i] = X[:, IX[OURS[k]]]
        J[:, 0, 0] = (X[:, IX["lhip"]] + X[:, IX["rhip"]]) / 2
        J[:, 0, 1] = (X[:, IX["lsho"]] + X[:, IX["rsho"]]) / 2
        # (Theirs runs the floor from its middle, y the other way from ours:
        # mirrored, left would be right.)
        J[..., 0] += 47
        J[..., 1] = 25 - J[..., 1]
        self.J = J
        self.M = dict(joints=JOINTS, calls=[])
        self.j = {k: i for i, k in enumerate(JOINTS)}
        self.pids = np.array([0])
        self.team = np.array([0])
        self.on = np.ones((n, 1), bool)
        self.t = np.arange(n) / HZ
        self.cont = np.ones(n, bool)
        self.cont[0] = False
        self.run = np.zeros(n, int)
        self.live = np.ones(n, bool)
        self.xy = J[:, :, 0, :2]
        self.learned = np.zeros((n, 1))
        self.fast = np.ones(n)
        f = J[:, :, [self.j["ankleL"], self.j["ankleR"]], 2], J[:, :, [self.j["toeL"], self.j["toeR"]], 2]
        self.foot_z = np.minimum(f[0] - 0.33, f[1] - 0.05)
        self.low = self.foot_z.min(-1)
        ball = d.get("ball")
        B = np.full((n0, 3), np.nan) if ball is None else np.asarray(ball, float)
        self.ball = np.repeat(B, 2, axis=0)[:n]
        self.ball[:, 0] += 47
        self.ball[:, 1] = 25 - self.ball[:, 1]
        self.to_ball = np.linalg.norm(self.xy - self.ball[:, None, :2], axis=-1)
        self.holder = np.full(n, -1)
        self.key = "/".join(map(str, d["id"]))

    def act(self, c, f):
        return "film"

    def runs_of(self, c, least=2):
        return [(0, self.n)] if self.n >= least else []


# Those that can be asked of one man and no ball.
ASK = ["jolt", "snap_arm", "snap_leg", "snap_trunk", "man_skips", "spins_round", "turns_and_back", "feet_slide", "glides", "backward_sprint", "steps_in_place", "mannequin", "legs_cross", "bent_wrong", "hang", "falls_too_fast"]


def main():
    D = pickle.load(open(sys.argv[1], "rb"))
    ask = sys.argv[2:] or ASK
    # (Live play only, and read well: the parts h and r - see body-physics.)
    D = [d for d in D if str(d["id"][1])[-1] in "hr" and len(d["X"]) >= 30]
    men = [Man(d) for d in D]
    minutes = sum(m.n for m in men) / HZ / 60
    out = {}
    print(f"{len(men)} stretches, {minutes:.1f} man-minutes")
    for k in ask:
        L = []
        for m in men:
            for x in BUGS[k]["f"](m):
                L.append((x[3] if len(x) > 3 else 1, m.key, x[2]))
        L.sort(key=lambda q: -q[0])
        out[k] = round(len(L) / minutes, 4)
        print(f"{k:16s} {len(L):4d}  {len(L) / minutes:6.2f} a man a minute", *(f"\n      {q[1]} {q[2]}" for q in L[:4]))
    if not sys.argv[2:]:
        file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "real.json")
        R = json.load(open(file)) if os.path.exists(file) else {}
        R["film"] = dict(minutes=round(minutes, 1), a_man_a_minute=out)
        json.dump(R, open(file, "w"), indent="\t")


if __name__ == "__main__":
    main()
