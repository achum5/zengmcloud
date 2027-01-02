# LOOSE BALLS DOWN ON THE FLOOR, and who goes after them: the same way on NBA
# tracking and ours (men and ball from above, ten times a second).
import numpy as np

import scan
from scan import _runs, det, flag, live_min

BAD = dict(loose_ignored=3)
# Flat out from now: as hard as a man pushes off (ft/s2), up to his top pace (ft/s).
PUSH, TOP = 20.0, 19.0


def soonest(d, v):
    """Seconds to be d ft on, going v ft/s that way already."""
    v = np.clip(v, -10, TOP)
    s = (TOP - v) / PUSH
    on = v * s + PUSH * s * s / 2
    return np.where(d < on, (np.sqrt(v * v + 2 * PUSH * np.maximum(d, 0)) - v) / PUSH, s + (d - on) / TOP)


def would_go(late, nearer, out):
    """How likely an NBA man runs at it (closing at over 6 ft/s), by how late he
    would be (s) and how many of his own side are nearer: fitted to 21 games.
    (The game's own: court3d/afterIt.ts.)"""
    x = -0.2 - 2.11 * max(late, 0) - 1.36 * min(0.5, max(0, -late)) - 0.36 * min(nearer, 3)
    x += (0.22 - 0.95 * min(nearer, 1) if out else 0) + 1.31 * max(0, late - 0.5)
    return 1 / (1 + np.exp(-x))


def balls(G):
    """Every ball loose in play that is down on the floor before it is somebody's
    or out: when, who goes, and how long nobody does."""
    if "loose" in G:
        return G["loose"]
    out = G["loose"] = []
    n, H, b, xy, seg = len(G["t"]), G["holds"], G["ball"], G["xy"], G["seg"]
    for k, (s, a, e) in enumerate(H):
        nx = H[k + 1] if k + 1 < len(H) else None
        lim = min(n, e + 80)
        cut = np.nonzero(seg[e - 1 : lim] != seg[e - 1])[0]
        if len(cut):
            lim = e - 1 + int(cut[0])
        got = nx[1] if nx and nx[1] < lim else None
        end = got if got is not None else lim
        past = (b[e:end, 0] < -0.3) | (b[e:end, 0] > 94.3) | (b[e:end, 1] < -0.3) | (b[e:end, 1] > 50.3)
        dead = np.nonzero(~G["live"][e - 1 : end])[0]
        over = e + int(np.argmax(past)) if past.any() else None
        if over is not None and (len(dead) == 0 or over <= e - 1 + dead[0] + 8):
            end, kind = over, "out"
        elif got is not None and len(dead) == 0:
            kind = "got"
        else:
            continue
        if end - e < 4 or not G["live"][e - 1 : min(end, e + 3)].all():
            continue
        hoop = G["hoop"][e - 1]
        near = (np.linalg.norm(b[e - 1 : end, :2] - hoop, axis=1) < 4) & (b[e - 1 : end, 2] > 8)
        shot = bool(near.any())
        f0 = e + (int(np.argmax(near)) if shot else 0)
        low = np.nonzero(b[f0:end, 2] < 1.3)[0]
        if len(low) == 0:
            continue
        f = f0 + int(low[0])
        mine = G["team"][e - 1, s]
        took = nx[0] if kind == "got" else -1
        inside = 0 < b[e - 1, 0] < 94 and 0 < b[e - 1, 1] < 50 and 0 < xy[e - 1, s, 0] < 94 and 0 < xy[e - 1, s, 1] < 50
        if end - f < 3 or not shot and (not inside or took == s or kind == "got" and G["team"][nx[1], took] == mine and end - e < 13):
            continue  # (A throw-in, his own dribble, a bounce pass.)
        if shot and kind == "got":
            ev = [x["kind"] for x in G["ev"] if f0 - 25 <= x["i"] <= f0 + 25]
            way = b[f0:end]
            net = (np.linalg.norm(way[:, :2] - hoop, axis=1) < 1) & (way[:, 2] < 9) & (way[:, 2] > 6.5)
            if "make" in ev and "miss" not in ev or net.sum() >= 2:
                continue
        P = b[min(end, n - 1), :2]
        T = (end - f) * scan.DT
        men = []
        for m in range(10):
            if m == took:
                continue
            to = P - xy[f, m]
            d = float(np.linalg.norm(to))
            v = float(np.nan_to_num(G["v"][f, m] @ to / max(d, 0.1)))
            way = np.linalg.norm(xy[f : end + 1, m] - P, axis=1)
            shut = max((way[i] - way[min(i + 4, len(way) - 1)]) / (scan.DT * max(1, min(4, len(way) - 1 - i))) for i in range(max(1, len(way) - 3)))
            men.append(dict(m=m, d=d, late=float(soonest(max(0, d - 2), v)) - T, going=shut, mine=bool(G["team"][f, m] == mine)))
        # How many NBA men would have run at it from where these are, and how many do.
        would = went = 0.0
        for side in (True, False):
            for nearer, m in enumerate(sorted((q for q in men if q["mine"] == side), key=lambda q: q["late"])):
                if m["d"] > 3.5 and m["late"] < 1.6:
                    would += would_go(m["late"], nearer, kind == "out")
                    went += m["going"] > 6
        D = np.linalg.norm(xy[f0:end] - b[f0:end, None, :2], axis=2)
        shut = np.zeros_like(D)
        if len(D) > 2:
            shut[1:-1] = (D[:-2] - D[2:]) / (2 * scan.DT)
            shut[0], shut[-1] = shut[1], shut[-2]
        idle = (b[f0:end, 2] < 7) & ~((shut > 4) | (D < 3.5)).any(1) & (D.min(1) < 12)
        none = max(_runs(idle), key=lambda r: r[1] - r[0], default=(0, 0))
        out.append(dict(f=f, kind=kind, shot=shot, men=men, would=would, went=went, idle=(f0 + none[0], f0 + none[1]), on=int(np.argmin(D[none[0]] if none[1] else D[0]))))
    return out


@det("loose_ignored", "live10", "Loose ball nobody goes for",
     "A ball down on the floor in play, or on its way out, under 7 ft with a man within 12 ft, and for .7 s nobody going at it at 4 ft/s or there already.")
def _(G):
    fl = []
    for x in balls(G):
        a, b = x["idle"]
        if b - a >= 7:
            fl.append(flag(G, a, (x["on"],), f"{(b - a) / 10:.1f} s, {'out' if x['kind'] == 'out' else 'in play'}"))
    return fl, live_min(G)


def measured(G, put):
    for x in balls(G):
        how = "on its way out" if x["kind"] == "out" else "a miss" if x["shot"] else "knocked loose"
        put("men who run at a loose ball on the floor", how, x["went"])
        put("... and NBA men would have, from where these are", how, x["would"])
