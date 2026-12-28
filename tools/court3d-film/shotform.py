#!/usr/bin/env python3
"""The jump shot every man of ours has learned (court3d/shotForm.data.ts).

    python3 shotform.py shots.npz ../../src/ui/views/LiveGame/court3d/shotForm.data.ts

shots.npz: NBA men's jump shots off game film, as numbers - a man's trunk, legs,
neck and arms thirty times a second, every shot on one clock, right-handers all -
and free throws. How it is read off film, and the file: see README.md.

Out of them: the middle of them all at some moments of it, the WAYS that men most
differ from it, and MEN - each so much of every way, as much as one real man has: a
man of ours shoots as one real man does, from the gather to his hand coming down.
The free throws the same, by themselves.
"""

import base64
import sys

import numpy as np
from scipy.ndimage import gaussian_filter1d

WAYS = 12
LINE_WAYS = 8
CLEAN, ROUGH = 40, 8
# The moments kept, seconds from the ball leaving his fingers.
AT = np.array(
    [-0.55, -0.47, -0.4, -0.34, -0.28, -0.23, -0.19, -0.155, -0.125, -0.095, -0.065]
    + [-0.03, 0, 0.03, 0.06, 0.1, 0.15, 0.21, 0.3, 0.4, 0.5, 0.6]
)
# (So far outside LIMITS in all, of how wide they are, a shot is an odd one, or badly
# read: nobody's.)
ODD = 1.85
# (Worked out in the game, not learned: his height, his toes.)
SKIP = ("legs", "toeN", "toeF")
# (Half a picture of film, seconds.)
HALF = 0.017
# His other arm let down by now, in the middle of them (seconds).
LETS_DOWN = 0.47

# What real men's shots are between, their odd ones out aside: elbow at the set and as
# it goes, upper arm and forearm raised, knees at the dip and in the air, trunk, turn,
# the arm held up after, hands apart (degrees; arm lengths).
LIMITS = dict(
    set=(86, 108), rel=(0, 39), raised=(51.5, 62), fore=(57, 80), knee=(62, 94),
    apart=(0, 36), air=(0, 28), lean=(-7, 11), back=(-10, 5), turn=(20, 50),
    held=(0.72, 1), tilt=(-6, 8), side=(8, 31), gset=(60, 92), hands=(0.5, 0.92),
    near=(0.5, 1.1), front=(0.68, 1.2),
)  # fmt: skip
def smooth(a, by):
    return np.stack(
        [gaussian_filter1d(a[:, j], by, mode="nearest") for j in range(a.shape[1])], 1
    )


# How wide his shoulders are apart from the middle of him and how long his upper arm and
# forearm are (feet, a man six and a half feet tall): the reader of the jump shots', the
# free throws' tracking, and our players' (poses.ts ATHLETE).
FILM = (0.6, 1.02, 0.92)
TRACKED = (0.535, 1.1, 0.88)
OURS = (0.684, 1.05, 0.863)


# AN UPRIGHT MAN IS UPRIGHT, whoever read him. Where a reader has a man's hips, his knees
# and his shoulders inside him is its own affair, no two have them in the same place, and
# ours are somewhere else again: men stood straight up after a free throw, their arms still
# up, are bent 13 degrees at the knee to both of these, and lean one degree on to the one
# and five and a half back to the other. So neither's angles are ours. How far a man is FROM
# how that reader has him stood straight up is. (Told the angles themselves, everybody of
# ours went up for his shot with his weight behind his feet, falling back.) Degrees, his
# trunk's and a knee's - of that less of it the more it is bent, and the thigh over it.
FILM_STOOD = (1.4, 13)
TRACKED_STOOD = (-5.5, 13)


def from_upright(Y, names, stood):
    """What a reader makes of a man, off how it has him stood straight up."""
    lean, straight = stood
    Y = Y.copy()
    Y[..., names.index("lean")] -= lean
    for leg in "NF":
        knee, hip = names.index("knee" + leg), names.index("hip" + leg)
        bent = Y[..., knee]
        less = straight * np.clip(1.2 - bent / 100, 0.3, 1)
        less = np.minimum(less, np.maximum(0, bent - 6))
        Y[..., knee] -= less
        Y[..., hip] -= less / 2
    return Y


def on_our_body(Y, names, his):
    """Which way his arms point with our man's hands where his were, his elbows bent as
    he had them and on the side he had them: ours is wider across the shoulders, and
    pointed just the same his hands were a foot and a half apart round the ball."""
    Y = Y.copy()
    half, upper, fore = his
    a, b = OURS[1:]
    for arm, side in (("N", -1), ("F", 1)):
        iu, jf = [[names.index(k + arm + c) for c in "fsu"] for k in ("up", "fo")]
        up, fo = [Y[..., i] / np.linalg.norm(Y[..., i], axis=-1, keepdims=True)
                  for i in (iu, jf)]  # fmt: skip
        to = up * upper + fo * fore
        bent = (up * fo).sum(-1, keepdims=True)
        to = to + np.array([0, side * (half - OURS[0]), 0])
        way = to / np.linalg.norm(to, axis=-1, keepdims=True)
        # (His elbow bent as it was.)
        far = np.sqrt(a * a + b * b + 2 * a * b * bent)
        out = up - (up * way).sum(-1, keepdims=True) * way
        out /= np.maximum(np.linalg.norm(out, axis=-1, keepdims=True), 1e-6)
        along = (a * a - b * b + far * far) / (2 * far)
        elbow = way * along + out * np.sqrt(np.maximum(0, a * a - along * along))
        Y[..., iu] = elbow / a
        Y[..., jf] = (way * far - elbow) / b
    return Y


def gone_rising(Y, names, at, dip):
    """The ball leaves a hand still on its way up: off by a picture or two where his is on
    its way down by then, that man's shot all that much later (`dip`, when he is lowest,
    with it)."""
    h = 1.05 * Y[:, :, names.index("upNu")] + 0.9 * Y[:, :, names.index("foNu")]
    fine = np.linspace(-0.1, 0.05, 151)
    out, dips = Y.copy(), np.array(dip, float)
    for i, v in enumerate(h):
        by = min(0, fine[np.interp(fine, at, v).argmax()] - HALF)
        if by < 0:
            out[i] = np.stack([np.interp(at + by, at, x) for x in Y[i].T], 1)
            dips[i] -= by
    return out, dips


def ways_of(y, seen, dip, weight, many):
    """The middle of some shots (shot, moment, number; one clock), the ways they most
    differ and how much of each every one has."""
    n, T, D = y.shape
    y = np.c_[(y * weight).reshape(n, -1), dip * 600]
    w = np.c_[seen.reshape(n, -1), np.ones(n)]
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
        P = V[:many]
        x = np.where(w > 0.3, y, mid + (x - mid) @ P.T @ P)
    z = (x - mid) @ P.T
    size = np.abs(z).max(0) / 4
    left = ((x - mid - z @ P) ** 2).sum() / ((x - mid) ** 2).sum()
    print(f"{n} shots, {many} ways: {100 * (1 - left):.0f}% of how they differ")
    return dict(
        mean=mid[:-1].reshape(T, D) / weight,
        ways=P[:, :-1].reshape(many, T, D) * size[:, None, None] / weight,
        men=z / size,
        dip=mid[-1] / 600,
        dips=P[:, -1] * size / 600,
    )


def learn(d):
    """The jump shots: the middle one, the ways men differ, and every man's own."""
    names = [str(n) for n in d["names"]]
    use = [i for i, n in enumerate(names) if n not in SKIP]
    at = d["at"]
    Y = on_our_body(from_upright(d["Y"], names, FILM_STOOD), names, FILM)
    Y, dip = gone_rising(Y, names, at, d["dip"])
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
    L = ways_of(
        Y[:, k][:, :, use], seen[:, k][:, :, use], dip, d["weight"][use], WAYS
    )

    def kept(v, by):
        v = smooth(v, by)
        return np.stack([np.interp(AT, at[k], x) for x in v.T], 1)

    L["mean"] = kept(L["mean"], 0.5)
    L["ways"] = np.stack([kept(w, 0.8) for w in L["ways"]])
    return dict(L, names=[names[i] for i in use])


def learn_line(d, names):
    """The free throws, the same: a man's legs and all, as he shoots them."""
    had = [str(n) for n in d["lineNames"]]
    use = [had.index(n) for n in names]
    Y = on_our_body(from_upright(d["line"], had, TRACKED_STOOD), had, TRACKED)
    Y, dip = gone_rising(Y, had, d["lineAt"], d["lineDip"])
    weight = d["weight"][[[str(n) for n in d["names"]].index(n) for n in names]]
    L = ways_of(Y[:, :, use], np.ones((*Y.shape[:2], len(use))), dip, weight, LINE_WAYS)
    return dict(L, at=d["lineAt"])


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
    half, long = OURS[0] / OURS[1], OURS[2] / OURS[1]
    a = np.array([0, -half, 0]) + up + fore * long
    b = np.array([0, half, 0]) + up2 + fore2 * long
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
    """Whose shot each man of ours has: a real one's, all of it - the clean ones first,
    then the flattest, a poor shooter's. Where there are more of ours than of them, one
    that is most of the way one real man's, the rest another's."""
    z = L["men"]
    m = [measures(L, x) for x in z]

    def off(m):
        return sum(max(0, a - m[n], m[n] - b) / (b - a) for n, (a, b) in LIMITS.items())

    good = [k for k in sorted(range(len(z)), key=lambda k: off(m[k])) if off(m[k]) < ODD]
    rough = sorted(good, key=lambda k: m[k]["raised"])[:ROUGH]
    clean = [k for k in good if k not in rough]
    print(f"{len(clean)} clean, {ROUGH} rough of {len(z)}")
    own = [z[k] for k in clean[:CLEAN]]
    rng = np.random.default_rng(12)
    while len(own) < CLEAN:
        a, b = rng.choice(clean, 2, False)
        x = 0.75 * z[a] + 0.35 * z[b]
        if off(measures(L, x)) < 0.3:
            own.append(x)
    return np.array(own + [z[k] for k in rough])


def written(L, who, F):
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

    def coarse(ways):
        return np.maximum(1e-9, np.abs(ways).reshape(-1, len(names)).max(0) / 127)

    step, line_step = coarse(L["ways"]), coarse(F["ways"])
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
	// A free throw, the same.
	lineAt: {listed(F["at"], 3)},
	line: "{packed(F["mean"] / one, "<i2")}",
	lineWays: "{packed(F["ways"] / line_step, np.int8)}",
	lineStep: {listed(line_step, 5)},
	lineDip: {listed(np.r_[F["dip"], F["dips"]], 4)},
	// Men, the clean ones first: so much of each way they differ (30 to one). And whose
	// free throws they are.
	many: {many},
	clean: {CLEAN},
	men: "{packed(np.clip(np.round(who * 30), -127, 127), np.int8)}",
	lineMen: "{packed(np.clip(np.round(F["men"] * 30), -127, 127), np.int8)}",
}};
export type ManId = {" | ".join(str(i) for i in range(many))};
"""


def main(shots, out):
    d = np.load(shots)
    L = learn(d)
    with open(out, "w") as f:
        f.write(written(L, men(L), learn_line(d, L["names"])))


if __name__ == "__main__":
    main(*sys.argv[1:])
