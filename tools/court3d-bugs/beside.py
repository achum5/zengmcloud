# WHAT CAN GO WRONG BESIDE THE FLOOR (see README.md): the benches, the coaches,
# the officials' own bodies, those working the game. Looked at 20 times a
# second (record.ts OFF), so an arm is called snapping by its speed. (Where the
# officials stand and who runs into them: around.py.)
import numpy as np
from detect import DT, bug, spells

BENCH = "benchStates in scene.ts, benchLife.ts"
CREW = "crew.ts, officials.ts"
WHO = dict(bench="bench", ref="official", coach="coach", photo="photographer", other="staff")


def each(G, kinds):
    """Every one of them, in stretches with no cut: (rows, his word, frames)."""
    O = G.off
    if O is None:
        return
    brk = np.cumsum(~G.cont)
    for pid in np.unique(O["pid"]):
        r = np.flatnonzero(O["pid"] == pid)
        k = O["kind"][r[0]]
        if k not in kinds:
            continue
        f = O["frame"][r]
        cut = np.flatnonzero((np.diff(f) != O["every"]) | (np.diff(brk[f]) != 0)) + 1
        for x in np.split(r, cut):
            if len(x) > 20:
                yield x, f"{WHO[k]} {pid}", O["frame"][x]


def worst_at(v, over, gap):
    """Where v tops `over`, the worst of each spell."""
    i = np.flatnonzero(v > over)
    for x in np.split(i, np.flatnonzero(np.diff(i) > gap) + 1) if len(i) else []:
        yield x[np.argmax(v[x])]


MOVING = ("bench", "ref", "coach", "other")


@bug("beside_snaps", "Somebody beside the floor snaps", "A bench man's, coach's or official's hand goes at over 55 ft/s beside his own hips, his head at over 24 or his knee at over 34: quicker than a man throws it.", 2, BENCH + "; " + CREW, "beside")
def _(G):
    for r, who, f in each(G, MOVING):
        O = G.off
        q = O["J"][r] - O["J"][r][:, :1]
        v = np.linalg.norm(np.diff(q, axis=0), axis=-1) / (O["every"] * DT)
        bars = dict(head=24, handL=55, handR=55, kneeL=34, kneeR=34)
        s = np.stack([v[:, O["j"][k]] / b for k, b in bars.items()], 1)
        for i in worst_at(np.nan_to_num(s.max(1)), 1, 10):
            k = list(bars)[int(s[i].argmax())]
            yield f[i + 1], [], f"{who}, {k} at {v[i, O['j'][k]]:.0f} ft/s, {G.anims[O['anim'][r[i]]]} > {G.anims[O['anim'][r[i + 1]]]}", s[i].max()


@bug("beside_spins", "Somebody beside the floor whips round", "A bench man, coach or official turns 60 degrees or more in .05 s.", 2, BENCH + "; " + CREW, "beside")
def _(G):
    for r, who, f in each(G, MOVING):
        d = np.degrees(np.abs((np.diff(G.off["yaw"][r]) + np.pi) % (2 * np.pi) - np.pi))
        for i in worst_at(d, 60, 10):
            yield f[i + 1], [], f"{who}, {d[i]:.0f} degrees, {G.anims[G.off['anim'][r[i + 1]]]}", d[i] / 60


@bug("beside_skips", "Somebody beside the floor jumps to another spot", "A bench man, coach or official goes at over 27 ft/s.", 3, BENCH + "; " + CREW, "beside")
def _(G):
    for r, who, f in each(G, MOVING):
        v = np.hypot(np.diff(G.off["x"][r]), np.diff(G.off["y"][r])) / (G.off["every"] * DT)
        for i in worst_at(v, 27, 10):
            yield f[i + 1], [], f"{who}, {v[i] * G.off['every'] * DT:.1f} ft in .05 s, {G.anims[G.off['anim'][r[i + 1]]]}", v[i] / 27


@bug("beside_vanishes", "Player gone between the floor and the bench", "From one sample to the next (.05 s, no cut) a player is nowhere, comes from nowhere, or is 3 ft or more from where he was as he joins or leaves the bench.", 3, BENCH, "beside")
def _(G):
    O = G.off
    if O is None:
        return
    F = np.unique(O["frame"])
    brk = np.cumsum(~G.cont)
    b = O["kind"] == "bench"
    for pid in np.union1d(np.unique(O["pid"][b]), G.pids):
        x = np.full((len(F), 2), np.nan)
        r = np.flatnonzero(b & (O["pid"] == pid))
        at = np.searchsorted(F, O["frame"][r])
        x[at] = np.stack([O["x"][r], O["y"][r]], 1)
        there = np.zeros(len(F), bool)
        there[at] = True
        c = G.col.get(int(pid))
        on = G.on[F, c] if c is not None else np.zeros(len(F), bool)
        if c is not None:
            x[on] = G.xy[F[on], c]
        here = there | on
        for i in np.flatnonzero((here[1:] != here[:-1]) | (there[1:] != there[:-1])):
            if brk[F[i]] != brk[F[i + 1]]:
                continue
            if here[i] != here[i + 1]:
                # (Off into the tunnel, past the edge of the picture: gone.)
                f = F[i] if here[i] else F[i + 1]
                if c is not None and G.man_uv is not None and on[i if here[i] else i + 1]:
                    u, v = G.man_uv[f, c]
                    if u < 0 or u > 1 or v < 0 or v > 1:
                        continue
                yield F[i + 1], [], f"{pid} {'gone from' if here[i] else 'come from nowhere to'} the {'floor' if on[i] or on[i + 1] else 'bench'}"
            elif np.linalg.norm(x[i + 1] - x[i]) > 3:
                yield F[i + 1], [], f"{pid}, {np.linalg.norm(x[i + 1] - x[i]):.0f} ft {'off' if on[i] else 'on'} the floor"


@bug("beside_on_floor", "Bench man or coach on the floor in play", "With the clock on, somebody off the bench, a coach or staff a foot or more inside the lines for .5 s or more.", 3, BENCH + "; " + CREW, "beside")
def _(G):
    for r, who, f in each(G, ("bench", "coach", "other")):
        x, y = G.off["x"][r], G.off["y"][r]
        deep = np.minimum(np.minimum(x, 94 - x), np.minimum(y, 50 - y))
        for a, b, q in spells((deep > 1) & G.live[f], deep, 10, 10):
            yield f[q], [], f"{who}, {deep[q]:.0f} ft in for {(b - a) * G.off['every'] * DT:.1f} s, {G.anims[G.off['anim'][r[q]]]}", 1 + deep[q] / 10


@bug("beside_floats", "Somebody beside the floor floats", "His lowest foot .6 ft or more off the floor for .6 s or more.", 2, BENCH + "; " + CREW, "beside")
def _(G):
    for r, who, f in each(G, MOVING):
        j = G.off["j"]
        toe = G.off["J"][r][:, [j["toeL"], j["toeR"]], 2].min(1)
        for a, b, q in spells(toe > 0.6, toe, 12, 4):
            yield f[q], [], f"{who}, {toe[q]:.1f} ft up for {(b - a) * G.off['every'] * DT:.1f} s, {G.anims[G.off['anim'][r[q]]]}", toe[q] / 0.6


@bug("beside_in_each_other", "Two beside the floor inside each other", "Two of the bench, coaches, officials and staff with their hips within .7 ft of each other for .4 s or more.", 2, BENCH + "; " + CREW, "beside")
def _(G):
    O = G.off
    if O is None:
        return
    brk = np.cumsum(~G.cont)
    hits = {}
    for f, r in zip(*groups(O["frame"])):
        p = O["J"][r, 0]
        d = np.linalg.norm(p[:, None] - p[None], axis=-1)
        d[np.tril_indices(len(r))] = 9
        for a, b in zip(*np.nonzero(d < 0.7)):
            hits.setdefault((O["pid"][r[a]], O["pid"][r[b]], O["kind"][r[a]], O["kind"][r[b]]), []).append((f, d[a, b]))
    for (p, q, k, m), L in hits.items():
        f = np.array([x[0] for x in L])
        for x in np.split(np.arange(len(f)), np.flatnonzero((np.diff(f) > 12) | (np.diff(brk[f]) != 0)) + 1):
            if (len(x) - 1) * O["every"] * DT >= 0.4:
                w = x[np.argmin([L[i][1] for i in x])]
                yield f[w], [], f"{WHO[k]} {p} and {WHO[m]} {q}, {L[w][1]:.1f} ft for {len(x) * O['every'] * DT:.1f} s"


def groups(f):
    F, at = np.unique(f, return_index=True)
    return F, np.split(np.arange(len(f)), at[1:])


@bug("through_the_sideline", "Man runs through somebody beside the floor", "A player's hips within .7 ft of a bench man's, a coach's, a photographer's or staff's.", 3, "where men run out of bounds: director.ts; " + CREW, "beside")
def _(G):
    O = G.off
    if O is None:
        return
    last = {}
    for f, r in zip(*groups(O["frame"])):
        r = r[O["kind"][r] != "ref"]
        for c in np.flatnonzero(G.on[f]):
            d = np.linalg.norm(O["J"][r, 0] - G.J[f, c, 0], axis=1) if len(r) else np.array([9.0])
            k = int(d.argmin())
            if d[k] < 0.7 and O["pid"][r[k]] != G.pids[c] and f - last.get((c, O["pid"][r[k]]), -999) > 60:
                yield f, [c], f"{WHO[O['kind'][r[k]]]} {O['pid'][r[k]]}, {d[k]:.1f} ft"
            if d[k] < 0.7:
                last[c, O["pid"][r[k]]] = f
