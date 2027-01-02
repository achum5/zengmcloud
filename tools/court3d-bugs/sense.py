# WHAT A MAN WOULD NOT CHOOSE TO DO, on men and ball from above, so that real
# tracking can be asked the same (nba.py): more of ../court3d-tape/scan/scan.py's
# own detectors, for the 3D bug finder. Same shape: (flags, base) off a game at
# ten frames a second.
import numpy as np

import scan
from scan import _runs, det, flag, live_min

BAD = dict(
    layup_passed_up=3, man_left_alone=3, runs_in_circles=2, crowd_round_nobody=2, under_own_rim=2, sprints_in_a_set=1, back_and_forth=2, far_heave=2,
    nobody_back=2, three_on_the_ball=2, stands_out_of_it=2, holds_it=2, ball_sky_high=2,
)


def _same(G, a, b):
    return b < len(G["t"]) and G["seg"][a] == G["seg"][b]


def _goes_at(G, i, team):
    """The rim a team goes at, its x: known (ours), or where it has shot at
    that quarter (tracking)."""
    if "rim0" in G:
        return float(G["rim0"][i] if team == 0 else 94 - G["rim0"][i])
    if "goes" not in G:
        at = {}
        for m in G["moves"]:
            if m["shot"]:
                j = m["throw"]
                at.setdefault((int(G["q"][j]), int(G["team"][j, m["from"]])), []).append(float(G["ball"][m["atrim"], 0]))
        G["goes"] = {k: 5.25 if np.median(v) < 47 else 88.75 for k, v in at.items() if len(v) > 3}
    return G["goes"].get((int(G["q"][i]), team))


@det("layup_passed_up", "live10", "Open at the rim and does not shoot",
     "With the ball within 8 ft of the rim and nobody within 5 ft for .6 s, and no shot in the next second and a half.")
def _(G):
    fl = []
    shots = {(m["from"], m["throw"]) for m in G["moves"] if m["shot"]}
    for s, a, b in G["holds"]:
        if not G["L"][a:b].any():
            continue
        D = np.linalg.norm(G["xy"][a:b] - G["xy"][a:b, s][:, None], axis=-1)
        D[:, G["team"][a] == G["team"][a, s]] = 99
        at = _goes_at(G, a, int(G["team"][a, s]))
        if at is None:
            continue
        away = np.hypot(G["xy"][a:b, s, 0] - at, G["xy"][a:b, s, 1] - 25)
        m = (away < 8) & (D.min(1) > 5) & G["L"][a:b]
        for x, y in _runs(m):
            if y - x >= 6 and not any(t == s and a + x <= f <= a + y + 15 for t, f in shots):
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s, {away[x]:.0f} ft out"))
                break
    return fl, live_min(G)


@det("man_left_alone", "live10", "Man off the ball nobody guards",
     "In a set a man within 26 ft of the rim with no defender within 13 ft for 2 s or more.")
def _(G):
    fl = []
    D = np.linalg.norm(G["xy"][:, :, None] - G["xy"][:, None], axis=-1)
    for s in range(10):
        foe = G["team"] != G["team"][:, s][:, None]
        near = np.where(foe, D[:, s], 99).min(1)
        m = G["SET"] & G["off"][:, s] & (near > 13) & (G["rim"][:, s] < 26) & (G["hold"] != s)
        for a, b in _runs(m):
            if b - a >= 20:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s, the nearest {near[a:b].min():.0f} ft"))
    return fl, live_min(G)


@det("runs_in_circles", "live10", "Runs round and ends where he was",
     "In a set a man runs 30 ft or more in 3.5 s and ends within 5 ft of where he began.")
def _(G):
    fl = []
    w = 35
    step = np.concatenate([np.zeros((1, 10)), np.linalg.norm(np.diff(G["xy"], axis=0), axis=-1)])
    way = np.cumsum(step, 0)
    ok = np.zeros(len(G["t"]), bool)
    ok[:-w] = (G["seg"][:-w] == G["seg"][w:]) & G["SET"][:-w] & G["SET"][w:]
    for s in range(10):
        long = np.zeros(len(ok))
        back = np.full(len(ok), 99.0)
        long[:-w] = way[w:, s] - way[:-w, s]
        back[:-w] = np.linalg.norm(G["xy"][w:, s] - G["xy"][:-w, s], axis=-1)
        last = -99
        for a, b in _runs(ok & (long > 30) & (back < 5)):
            if a - last > w:
                fl.append(flag(G, a, (s,), f"{long[a]:.0f} ft"))
                last = b
    return fl, live_min(G)


@det("crowd_round_nobody", "live10", "Three defenders round a man without the ball",
     "In a set three defenders within 6 ft of a man off the ball 12 ft or more from the rim and from the ball, for 1 s.")
def _(G):
    fl = []
    D = np.linalg.norm(G["xy"][:, :, None] - G["xy"][:, None], axis=-1)
    far = np.linalg.norm(G["xy"] - G["ball"][:, None, :2], axis=-1)
    for s in range(10):
        foe = G["team"] != G["team"][:, s][:, None]
        m = G["SET"] & G["off"][:, s] & (((D[:, s] < 6) & foe).sum(1) >= 3) & (G["rim"][:, s] > 12) & (far[:, s] > 12)
        for a, b in _runs(m):
            if b - a >= 10:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("under_own_rim", "live10", "Stands right under the basket",
     "In a set a man on offense without the ball stands within 3.5 ft of the rim for 1.5 s or more.")
def _(G):
    fl = []
    for s in range(10):
        m = G["SET"] & G["off"][:, s] & (G["rim"][:, s] < 3.5) & (G["spd"][:, s] < 3) & (G["hold"] != s)
        for a, b in _runs(m):
            if b - a >= 15:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s"))
    return fl, live_min(G)


@det("sprints_in_a_set", "live10", "Full sprint in a set play",
     "In a set a man over 18 ft/s for .5 s or more without the ball near him (12 ft).")
def _(G):
    fl = []
    far = np.linalg.norm(G["xy"] - G["ball"][:, None, :2], axis=-1)
    for s in range(10):
        for a, b in _runs(G["SET"] & (G["spd"][:, s] > 18) & (far[:, s] > 12)):
            if b - a >= 5:
                fl.append(flag(G, a, (s,), f"{G['spd'][a:b, s].max():.0f} ft/s"))
    return fl, live_min(G)


@det("back_and_forth", "live10", "Two men pass it back and forth",
     "The same two men pass it to each other three times running, inside 6 s, in a set.")
def _(G):
    fl = []
    mv = [m for m in G["moves"] if m["same"] and not m["shot"] and m["from"] != m["to"]]
    for x, y, z in zip(mv, mv[1:], mv[2:]):
        if x["from"] == y["to"] == z["from"] and x["to"] == y["from"] == z["to"] and z["catch"] - x["throw"] < 60:
            if G["SET"][x["throw"]] and _same(G, x["throw"], z["catch"]):
                fl.append(flag(G, x["throw"], (x["from"], x["to"]), f"{(z['catch'] - x['throw']) / 10:.1f} s"))
    return fl, live_min(G)


@det("far_heave", "live10", "Long heave with time left",
     "A shot from 31 ft or more in the first 18 s of a possession, over 4 s left in the quarter.")
def _(G):
    fl = []
    for m in G["moves"]:
        i, s = m["throw"], m["from"]
        if not m["shot"] or not G["L"][max(0, i - 3)] or not G["off"][i, s]:
            continue
        a = i
        while a > 0 and i - a < 180 and G["seg"][a - 1] == G["seg"][i] and (G["hold"][a - 1] < 0 or G["team"][a - 1, G["hold"][a - 1]] == G["team"][i, s]):
            a -= 1
        if 31 <= G["rim"][i, s] < 60 and G["gc"][i] % 720 > 4 and i - a < 180:
            fl.append(flag(G, i, (s,), f"{G['rim'][i, s]:.0f} ft"))
    return fl, live_min(G)


@det("nobody_back", "live10", "Nobody gets back",
     "The ball over half court with no defender between it and the rim, 2 s or more after it changed hands.")
def _(G):
    fl = []
    last = -99
    for (s1, a1, b1), (s2, a2, b2) in zip(G["holds"], G["holds"][1:]):
        if G["team"][a1, s1] == G["team"][a2, s2] or G["seg"][b1 - 1] != G["seg"][a2]:
            continue
        for i in range(a2 + 20, min(a2 + 70, len(G["t"]))):
            if G["seg"][i] != G["seg"][a2] or not G["L"][i]:
                break
            if G["hold"][i] >= 0 and G["team"][i, G["hold"][i]] != G["team"][a2, s2]:
                break
            x = abs(G["ball"][i, 0] - G["hoop"][i, 0])
            if 12 < x < 45:
                foe = G["team"][i] != G["team"][a2, s2]
                if (np.abs(G["xy"][i, foe, 0] - G["hoop"][i, 0]) > x).all() and i - last > 60:
                    fl.append(flag(G, i, (s2,), f"{x:.0f} ft from the baseline's rim"))
                    last = i
                    break
    return fl, live_min(G)


@det("three_on_the_ball", "live10", "Three defenders chase the ball out on the floor",
     "In a set three or more defenders within 6 ft of the man with the ball 18 ft or more from the rim, for .8 s.")
def _(G):
    fl = []
    for s, a, b in G["holds"]:
        D = np.linalg.norm(G["xy"][a:b] - G["xy"][a:b, s][:, None], axis=-1)
        foe = G["team"][a:b] != G["team"][a:b, s][:, None]
        m = G["SET"][a:b] & G["off"][a:b, s] & (((D < 6) & foe).sum(1) >= 3) & (G["rim"][a:b, s] > 18)
        for x, y in _runs(m):
            if y - x >= 8:
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s"))
                break
    return fl, live_min(G)


@det("stands_out_of_it", "live10", "Man on offense stands far out of the play",
     "In a set a man on offense without the ball 36 ft or more from the rim and under 3 ft/s for 2 s or more.")
def _(G):
    fl = []
    for s in range(10):
        m = G["SET"] & G["off"][:, s] & (G["rim"][:, s] > 36) & (G["spd"][:, s] < 3) & (G["hold"] != s)
        for a, b in _runs(m):
            if b - a >= 20:
                fl.append(flag(G, a, (s,), f"{(b - a) / 10:.1f} s, {G['rim'][a, s]:.0f} ft out"))
    return fl, live_min(G)


@det("holds_it", "live10", "Holds the ball and holds it",
     "In a set a man with the ball off the floor (never under 2 ft) for 4 s or more, over 12 ft from the rim.")
def _(G):
    fl = []
    for s, a, b in G["holds"]:
        m = G["SET"][a:b] & G["off"][a:b, s] & (G["ball"][a:b, 2] > 2) & (G["rim"][a:b, s] > 12)
        for x, y in _runs(m):
            if y - x >= 40:
                fl.append(flag(G, a + x, (s,), f"{(y - x) / 10:.1f} s"))
                break
    return fl, live_min(G)




@det("ball_sky_high", "live10", "Ball goes up into the lights",
     "The ball over 19 ft up, off a shot or the rim (a heave of 50 ft and more goes there).")
def _(G):
    fl = []
    last = -99
    for a, b in _runs(G["ball"][:, 2] > 19):
        u, v = max(0, a - 10), min(len(G["ball"]) - 1, b + 10)
        far = np.linalg.norm(G["ball"][v, :2] - G["ball"][u, :2]) > 50
        if a - last > 10 and b - a >= 2 and G["L"][max(0, a - 10) : b].any() and not far:
            fl.append(flag(G, a, (), f"{G['ball'][a:b, 2].max():.0f} ft"))
        last = b
    return fl, live_min(G)


assert set(BAD) <= set(scan.DETS)
