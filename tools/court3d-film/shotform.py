#!/usr/bin/env python3
"""The jump shot every man of ours has learned (court3d/shotForm.data.ts).

    python3 shotform.py shots.npz ../../src/ui/views/LiveGame/court3d/shotForm.data.ts

shots.npz: NBA men's jump shots off game film, as numbers - a man's trunk, legs,
neck and arms thirty times a second, every shot on one clock, right-handers all -
and free throws. How it is read off film, and the file: see README.md.

Out of them: the middle of them all at some moments of it, the WAYS that men most
differ from it, and MEN - each so much of every way, drawn from between real ones
and kept only where all of him is as real men's shots are (LIMITS). No one man's
shot is in it.
"""

import base64
import sys

import numpy as np
from scipy.ndimage import gaussian_filter1d

WAYS = 6
CLEAN, ROUGH = 40, 8
# The moments kept, seconds from the ball leaving his fingers.
AT = np.array(
    [-0.55, -0.47, -0.4, -0.34, -0.28, -0.23, -0.19, -0.155, -0.125, -0.095, -0.065]
    + [-0.03, 0, 0.03, 0.06, 0.1, 0.15, 0.21, 0.3, 0.4, 0.5, 0.6]
)
# (Worked out in the game, not learned: his height, his toes.)
SKIP = ("legs", "toeN", "toeF")
# His other arm let down by now, in the middle of them (seconds).
LETS_DOWN = 0.47

# What real men's shots are between, their odd ones out aside: elbow at the set and as
# it goes, upper arm and forearm raised, knees at the dip and in the air, trunk, turn,
# the arm held up after, hands apart (degrees; arm lengths).
LIMITS = dict(
    set=(86, 108), rel=(0, 39), raised=(51.5, 62), fore=(57, 80), knee=(68, 100),
    apart=(0, 36), air=(4, 40), lean=(-6, 12), back=(-9, 6), turn=(20, 50),
    held=(0.72, 1), tilt=(-6, 8), side=(8, 31), gset=(60, 92), hands=(0.5, 0.92),
    near=(0.5, 1.1), front=(0.68, 1.2),
)  # fmt: skip
# ... and a poor shooter's: flatter, let down at once.
ROUGH_LIMITS = dict(
    LIMITS, raised=(40, 51), fore=(45, 80), held=(-1, 0.8), set=(80, 118),
    rel=(0, 46), side=(5, 40), knee=(58, 100), apart=(0, 50), lean=(-12, 16),
    back=(-14, 10), near=(0.42, 1.1), hands=(0.45, 0.98), air=(0, 45), gset=(50, 100),
)  # fmt: skip


def smooth(a, by):
    return np.stack(
        [gaussian_filter1d(a[:, j], by, mode="nearest") for j in range(a.shape[1])], 1
    )


def hands_apart(Y, at, names):
    """(One camera draws hands held up in front of him to the middle of him.)"""
    by = np.interp(at, [-0.08, 0.05], [0, 1])
    Y[:, names.index("foFs")] += 0.08 * by
    Y[:, names.index("foNs")] -= 0.04 * by
    Y[:, names.index("upNs")] -= 0.02 * by


def learn(d):
    """The middle shot, the ways men differ and how much of each every shot has."""
    names = [str(n) for n in d["names"]]
    use = [i for i, n in enumerate(names) if n not in SKIP]
    own = [names[i] for i in use]
    at, W = d["at"], d["weight"]
    Y = d["Y"].copy()
    seen = np.repeat(d["seen"][:, :, None], Y.shape[2], 2)
    arm = {a: [i for i, n in enumerate(names) if n[:2] in ("up", "fo") and n[2:3] == a]
           for a in "NF"}  # fmt: skip
    r0 = np.argmin(abs(at))
    # An arm let down after it is no part of the shot: his shooting arm's left out from
    # there, the other's let down when the middle man's is.
    for i in range(len(Y)):
        drop = {}
        for a in "NF":
            y = Y[i][:, names.index(f"up{a}u")]
            k = np.where(y[r0 + 3 :] < y[r0 : r0 + 4].mean() - 0.45)[0]
            drop[a] = at[r0 + 3 + k[0]] if len(k) else 9
        seen[i][np.ix_(at > drop["N"] - 0.13, arm["N"])] = 0
        if drop["F"] < 1:
            to = np.clip(drop["F"], 0.3, 0.62)
            t = np.where(
                at <= 0.1,
                at,
                np.where(
                    at <= LETS_DOWN,
                    0.1 + (at - 0.1) * (to - 0.1) / (LETS_DOWN - 0.1),
                    at - LETS_DOWN + to,
                ),
            )
            for j in arm["F"]:
                Y[i][:, j] = np.interp(t, at, Y[i][:, j])
        else:
            seen[i][np.ix_(at > 0.38, arm["F"])] = 0

    k = (at >= -0.6) & (at <= 0.62)
    y = (Y[:, k] * W)[:, :, use]
    n, T, D = y.shape
    y = np.c_[y.reshape(n, -1), d["dip"] * 600]
    w = np.c_[seen[:, k][:, :, use].reshape(n, -1), np.ones(n)]
    x = np.where(w > 0.3, y, np.nan)
    mid = np.nanmean(x, 0)
    # (A badly read shot counts no more than its share.)
    for _ in range(4):
        off = np.sqrt(np.nanmean((x - mid) ** 2, 1))
        g = 1 / np.maximum(1, off / np.median(off))
        has = np.where(np.isnan(x), 0, 1) * g[:, None]
        mid = np.nansum(x * g[:, None], 0) / np.sum(has, 0)
    # (What wasn't seen of a shot: as the rest of it says.)
    x = np.where(np.isnan(x), mid, x)
    for _ in range(40):
        _, _, V = np.linalg.svd((x - mid) * g[:, None], full_matrices=False)
        P = V[:WAYS]
        x = np.where(w > 0.3, y, mid + (x - mid) @ P.T @ P)
    z = (x - mid) @ P.T
    size = z.std(0)

    def kept(v, by):
        a = smooth(v[:-1].reshape(T, D), by) / W[use]
        return np.stack([np.interp(AT, at[k], a[:, j]) for j in range(D)], 1)

    M = kept(mid, 0.5)
    hands_apart(M, AT, own)
    return dict(
        names=own,
        mean=M,
        ways=np.stack([kept(P[j] * size[j], 1.1) for j in range(WAYS)]),
        men=z / size,
        dip=mid[-1] / 600,
        dips=P[:, -1] * size / 600,
        use=use,
    )


def measures(L, z):
    """What LIMITS holds of the shot of a man who has so much (z) of every way."""
    Y = L["mean"] + np.tensordot(z, L["ways"], 1)
    of = {n: Y[:, i] for i, n in enumerate(L["names"])}

    def way(a):
        v = np.stack([of[a + c] for c in "fsu"], 1)
        return v / np.linalg.norm(v, axis=1, keepdims=True)

    def bend(a, b):
        return np.degrees(np.arccos(np.clip((a * b).sum(-1), -1, 1)))

    def at(t):
        return int(np.argmin(abs(AT - t)))

    def raised(v):
        return np.degrees(np.arcsin(v))

    up, fore, up2, fore2 = way("upN"), way("foN"), way("upF"), way("foF")
    elbow, other = bend(up, fore), bend(up2, fore2)
    kn, kf = of["kneeN"], of["kneeF"]
    # (His wrists from the middle of his shoulders, in upper arms.)
    a = np.array([0, -0.55, 0]) + up + fore * 0.92
    b = np.array([0, 0.55, 0]) + up2 + fore2 * 0.92
    gap = np.linalg.norm(a - b, axis=1)
    return dict(
        set=elbow[at(-0.23) : at(-0.095) + 1].max(),
        rel=elbow[at(0)],
        raised=raised(up[at(0.09), 2]),
        fore=raised(fore[at(0.14), 2]),
        knee=(kn[: at(-0.2)] + kf[: at(-0.2)]).max() / 2,
        apart=np.abs(kn - kf)[at(-0.4) : at(0.2)].max(),
        air=min(kn[at(0) : at(0.25)].min(), kf[at(0) : at(0.25)].min()),
        lean=of["lean"][at(0)],
        back=of["lean"][at(0.2)],
        turn=of["turn"][at(0)],
        held=up[at(0.45), 2],
        tilt=of["tilt"][at(0)],
        side=raised(-up[at(-0.2), 1]),
        gset=other[at(-0.2)],
        hands=gap[at(-0.4) : at(-0.03)].max(),
        near=gap.min(),
        front=a[at(-0.19), 0],
    )


def men(L):
    """Men as far apart from each other as real ones are."""
    rng = np.random.default_rng(12)

    def fits(z, limits):
        m = measures(L, z)
        return all(a <= m[k] <= b for k, (a, b) in limits.items())

    def draw():
        # (Between three real ones, a little further out than the middle of them.)
        w = rng.dirichlet([0.7] * 3)
        z = w @ L["men"][rng.choice(len(L["men"]), 3, False)]
        return z / np.sqrt((w**2).sum()) + rng.normal(0, 0.35, WAYS)

    def spread(pool, first, many):
        out = [first]
        while len(out) < many:
            c = pool[rng.choice(len(pool), 25, False)]
            near = np.linalg.norm(c[:, None] - np.array(out)[None], axis=2).min(1)
            out.append(c[np.argmax(near)])
        return out

    pool = []
    while len(pool) < 900:
        z = draw()
        if fits(z, LIMITS) and np.linalg.norm(z) < 3.2:
            pool.append(z)
    pool = np.array(pool)
    clean = spread(pool, pool[np.argmin(np.linalg.norm(pool, axis=1))], CLEAN)
    pool = []
    while len(pool) <= 120:
        z = draw() * 1.15
        if fits(z, ROUGH_LIMITS) and np.linalg.norm(z) < 4:
            pool.append(z)
    pool = np.array(pool)
    return np.array(clean + spread(pool, pool[0], ROUGH))


def written(L, who, free, free_at, free_dip):
    names = L["names"]
    # (What one is in the numbers written: directions finest, degrees to a twentieth.)
    one = np.array(
        [
            0.001 if n[:2] in ("up", "fo") else 0.005 if n.startswith("wide") else 0.05
            for n in names
        ]
    )

    def packed(a, kind):
        return base64.b64encode(np.round(a).astype(kind).tobytes()).decode()

    def listed(a, places):
        s = [f"{v:.{places}f}".rstrip("0").rstrip(".") or "0" for v in a]
        return "[" + ", ".join(s) + "]"

    step = np.abs(L["ways"]).reshape(-1, len(names)).max(0) / 127
    many = CLEAN + ROUGH
    return f"""// Written by tools/court3d-film/shotform.py (see its README): do not edit.
export const SHOT_FORM = {{
	has: {str(names).replace("'", '"')},
	// A jump shot: when (seconds from the ball leaving his fingers), the middle of them
	// all, and what each way they differ is of it.
	at: {listed(AT, 3)},
	mean: "{packed(L["mean"] / one, "<i2")}",
	ways: "{packed(L["ways"] / step, np.int8)}",
	step: {listed(step, 5)},
	// The bottom of his dip: the middle one's, and what each way they differ is of that.
	dip: {listed(np.r_[L["dip"], L["dips"]], 4)},
	// A free throw, the middle of them.
	lineAt: {listed(free_at, 3)},
	line: "{packed(free / one, "<i2")}",
	lineDip: {free_dip:.3f},
	// Men, the clean ones first: so much of each way they differ (30 to one).
	many: {many},
	clean: {CLEAN},
	men: "{packed(np.clip(np.round(who * 30), -127, 127), np.int8)}",
}};
export type ManId = {" | ".join(str(i) for i in range(many))};
"""


def main(shots, out):
    d = np.load(shots)
    L = learn(d)
    free = d["free"].mean(0)
    hands_apart(free, d["freeAt"], L["names"])
    with open(out, "w") as f:
        f.write(written(L, men(L), free, d["freeAt"], float(d["freeDip"])))


if __name__ == "__main__":
    main(*sys.argv[1:])
