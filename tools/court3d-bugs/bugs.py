# THE 3D BUG FINDER'S LOOK THROUGH WHAT WAS RECORDED (see README.md here): every
# detector (detect.py) over every part, counted a game, weighed by who would see
# it and how bad it looks, ranked - beside another build's (--base).
#
#   python3 bugs.py --out DIR [--base OTHERDIR] [--only a,b] [--jobs 4]
#
# Real men (real.json, off film) and real games (nba.json, off tracking) do some
# of it too: only what ours do beyond that counts.
#
# Writes DIR/list.md (the ranked list, then the flow beside the NBA's),
# DIR/bugs.json (every count) and DIR/moments.tsv (every moment of every one of
# them, worst first).
import argparse
import glob
import json
import os
import sys
import time
import warnings
from collections import Counter, defaultdict
from multiprocessing import Pool

import numpy as np

import around  # noqa: F401 (more of detect.BUGS)
import beside  # noqa: F401 (and more)
import nba
from detect import BUGS
from part import Part

warnings.simplefilter("ignore", RuntimeWarning)

# A game's worth of game clock, seconds.
GAME = 48 * 60
# How much one sight of it counts, by how bad it looks (1 to 5).
WEIGHT = {1: 0.3, 2: 1, 3: 3, 4: 9, 5: 20}
HERE = os.path.dirname(os.path.abspath(__file__))
REAL = json.load(open(os.path.join(HERE, "real.json")))["film"]["a_man_a_minute"]
NBA = json.load(open(nba.KEPT))
# What the film reader tells well enough to hold ours against (feet and crossed
# shins it does not: it swaps legs, and its feet swim).
FILM = {"glides", "backward_sprint", "steps_in_place", "hang", "jolt", "snap_arm", "snap_trunk", "man_skips", "mannequin", "spins_round", "turns_and_back"}
# Shown at up to this much quicker than real, by default, it is seen.
SEEN_FAST = 1.5


def eyes(G, f, men):
    """How likely somebody watching has it under his eyes: they are on the
    ball, and what is round it; less the farther off."""
    if G.fast[f] > SEEN_FAST:
        return 0.0
    return near(G, f, men)


def near(G, f, men):
    """The same for who watches whole possessions: nothing run past."""
    if not men:
        return 1.0
    d = np.nanmin(G.to_ball[f, men])
    return 1.0 if d < 10 else 0.5 if d < 22 else 0.25 if d < 40 else 0.05


def clock(G, f):
    c = G.clock[f]
    return f"{int(c // 60)}:{int(c % 60):02d}" if np.isfinite(c) else "-"


def one(job):
    prefix, only = job
    G = Part(prefix)
    out = []
    spent = {}
    for name, B in BUGS.items():
        if only and name not in only:
            continue
        t = time.time()
        for x in B["f"](G):
            f, men, note = int(x[0]), [int(c) for c in x[1]], x[2]
            sev = float(x[3]) if len(x) > 3 else 1.0
            # (The first second and a half after a cut: the recorder's own
            # start, not the game's.)
            a = f
            while a > 0 and G.cont[a] and f - a < 90:
                a -= 1
            if f - a < 20 and B["group"] in ("bodies", "contact"):
                continue
            out.append(
                dict(
                    bug=name,
                    part=G.key,
                    ms=round(float(G.t[f]) * 1000 + G.t0),
                    clock=clock(G, f),
                    men=[int(G.pids[c]) for c in men],
                    note=note,
                    sev=round(sev, 3),
                    eyes=eyes(G, f, men),
                    near=near(G, f, men),
                    # (None: nobody, or a man not on the floor at that frame.)
                    learned=round(float(np.nanmax(G.learned[f, men])), 2) if men and not np.isnan(G.learned[f, men]).all() else None,
                )
            )
        spent[name] = time.time() - t
    # (The tracking's own, measured the same on both.)
    F = None if only else nba.tape(G)
    D, flow, mins = {}, {}, 0.0
    if F is not None:
        t = time.time()
        mins = float(nba.scan.live_min(F))
        for name, (flags, base) in nba.dets(F, "sim").items():
            D[name] = base
            for x in flags:
                f = int(F["fi"][x["i"]])
                men = [G.col[p] for p in x["pids"]]
                out.append(
                    dict(
                        bug=name, part=G.key, ms=round(float(G.t[f]) * 1000 + G.t0), clock=clock(G, f), men=x["pids"],
                        note=x["note"], sev=1.0, eyes=eyes(G, f, men), near=near(G, f, men), learned=None,
                    )
                )
        flow = nba.flow(F)
        spent["beside the NBA"] = time.time() - t
    return out, G.played, (G.n / 60), G.M["errors"], spent, D, flow, mins, float(G.on.sum() / 60 / 60), [k for k, v in (("around", G.refs), ("phone", G.phone_uv), ("beside", G.off)) if v is not None]


def look(out, only, jobs):
    parts = sorted(p[:-4] for p in glob.glob(os.path.join(out, "rec", "*.f32")) if os.path.exists(p[:-4] + ".json"))
    with Pool(jobs) as pool:
        got = pool.map(one, [(p, only) for p in parts], 1)
    spent = defaultdict(float)
    for g in got:
        for k, v in g[4].items():
            spent[k] += v
    return dict(
        moments=[m for g in got for m in g[0]],
        each={
            os.path.basename(p): dict(played=g[1], secs=g[2], errors=g[3], base=g[5], flow=g[6], live_min=g[7], men_min=g[8], has=g[9])
            for p, g in zip(parts, got)
        },
        spent={k: round(v, 1) for k, v in sorted(spent.items(), key=lambda q: -q[1])},
    )


def over(R, parts=None):
    """A run added up, over all its parts or some of them."""
    E = [v for k, v in R["each"].items() if parts is None or k in parts]
    return dict(
        moments=[m for m in R["moments"] if parts is None or m["part"] in parts],
        parts=len(E),
        games=max(sum(e["played"] for e in E) / GAME, 1e-9),
        minutes=sum(e["secs"] for e in E) / 60,
        errors=[x for e in E for x in e["errors"]],
        base={n: sum(e["base"].get(n, 0) for e in E) for n in NBA["moments"]},
        flow=together([e["flow"] for e in E]),
        live_min=sum(e["live_min"] for e in E),
        men_min=sum(e["men_min"] for e in E),
        has={k for k in ("around", "phone", "beside") if all(k in e.get("has", ["around"]) for e in E)},
    )


def unseen(name, R):
    """What a recording from before it was looked at can't say."""
    if name not in BUGS:
        return False
    g = BUGS[name]["group"]
    need = "phone" if name.startswith("phone_") else "around" if g in ("officials", "camera") else g
    return need in ("phone", "around", "beside") and need not in R["has"]


def together(L):
    out = defaultdict(lambda: defaultdict(list))
    for g in L:
        for k, v in g.items():
            for h, x in v.items():
                out[k][h] += x
    return out


def beside(R):
    """The flow's measures, ours and the NBA's: how far off, in the NBA's own
    spread between one possession and the next, worst first."""
    rows = []
    for name, splits in NBA["flow"].items():
        for how, N in splits.items():
            v = np.array(R["flow"].get(name, {}).get(how, []))
            if len(v) < 12:
                continue
            m, sd = float(v.mean()), float(v.std())
            few = (sd**2 / len(v) + N["sd"] ** 2 / N["n"]) ** 0.5
            off = (m - N["mean"]) / max(N["sd"], 1e-9)
            lo, hi = min(N["games"]), max(N["games"])
            rows.append(
                dict(name=name, how=how, ours=m, nba=N["mean"], n=len(v), off=off, sure=abs(m - N["mean"]) / max(few, 1e-9),
                     out=not lo <= m <= hi, q=[round(float(x), 2) for x in np.percentile(v, [10, 50, 90])],
                     nba_q=[round(N["q"][0], 2), round(N["q"][2], 2), round(N["q"][4], 2)])
            )
    # (Off by chance: not sure yet, or an NBA game's average goes there too.)
    rows.sort(key=lambda r: (-(r["sure"] > 3 and r["out"]), -abs(r["off"])))
    return rows


def rates(R):
    by = defaultdict(list)
    for m in R["moments"]:
        by[m["bug"]].append(m)
    out = {}
    for name, B in BUGS.items():
        L = by.get(name, [])
        n = len(L) / max(R["games"], 1e-9)
        seen = sum(m["eyes"] for m in L) / max(R["games"], 1e-9)
        # (Of what is seen, the share beyond what real men do on film.)
        film = REAL.get(name, 0) * R["men_min"] / max(R["games"], 1e-9) if name in FILM else None
        more = max(0.0, 1 - film / n) if film is not None and n else 1.0
        out[name] = dict(n=n, seen=seen, real=film, score=seen * more * WEIGHT[B["bad"]], bad=B["bad"], title=B["title"], cause=B["cause"])
    for name, N in NBA["moments"].items():
        b = R["base"].get(name, 0)
        if not b:
            continue
        L = by.get(name, [])
        n = len(L) / max(R["games"], 1e-9)
        seen = sum(m["eyes"] for m in L) / max(R["games"], 1e-9)
        real = N["n"] / max(N["base"], 1e-9) * b / max(R["games"], 1e-9)
        more = max(0.0, 1 - real / n) if n else 0.0
        bad = nba.BAD.get(name, 2)
        out[name] = dict(n=n, seen=seen, real=real, score=seen * more * WEIGHT[bad], bad=bad, title=N["title"], cause="")
    return out


def worst(moments, now, most=12):
    """One bad moment sets off many checks: the stretches of a second with the
    most going wrong in them at once. Each kind of thing counts by how bad it
    looks, a quarter more for each other man it happens to; what real games
    have too counts for nothing, what is run past by default a third."""
    by = defaultdict(list)
    for m in moments:
        r = now[m["bug"]]
        if r["bad"] > 1 and not (r["real"] and r["score"] < 0.5 * r["seen"] * WEIGHT[r["bad"]]):
            by[m["part"]].append(m)
    out = []
    for part, L in by.items():
        L = sorted(L, key=lambda m: m["ms"])
        sums = []
        for i, m in enumerate(L):
            kinds = defaultdict(list)
            for x in L[i:]:
                if x["ms"] > m["ms"] + 1000:
                    break
                e = x["eyes"] or x.get("near", 0) / 3
                kinds[x["bug"]].append(WEIGHT[now[x["bug"]]["bad"]] * min(x["sev"], 3) * e)
            sums.append((sum(max(v) * (1 + 0.25 * (len(v) - 1)) for v in kinds.values()), i, kinds))
        taken = []
        for s, i, kinds in sorted(sums, key=lambda q: -q[0]):
            at = L[i]["ms"]
            if len(taken) < most and all(abs(at - u) > 3000 for u in taken):
                taken.append(at)
                inside = [x for x in L[i:] if x["ms"] <= at + 1000]
                out.append(dict(part=part, ms=at, score=s, kinds=kinds, inside=inside))
    return sorted(out, key=lambda q: -q["score"])[:most]


def before(was, now, games):
    """What it was in the other run and is now, over the same parts, and if the
    change is more than luck."""
    if was is None or now is None:
        return " - |"
    luck = ((max(now["n"], 1 / games) + max(was["n"], 1 / games)) / games) ** 0.5
    d = now["n"] - was["n"]
    return f" {was['n']:.1f} > {now['n']:.1f}{' **better**' if d < -2.5 * luck else ' **WORSE**' if d > 2.5 * luck else ''} |"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--base", help="another run's --out: what it was there, over the same parts")
    ap.add_argument("--only")
    ap.add_argument("--owners", default="/mnt/project-files/threads/3d-bug-finder/owners.json", help="who is on what: {detector: whose}")
    ap.add_argument("--jobs", type=int, default=4)
    a = ap.parse_args()
    only = set(a.only.split(",")) if a.only else None
    owners = json.load(open(a.owners)) if os.path.exists(a.owners) else {}
    raw = look(a.out, only, a.jobs)
    R = over(raw)
    now = rates(R)
    was, W = None, None
    if a.base:
        B = json.load(open(os.path.join(a.base, "bugs.json")))
        same = set(B["each"]) & set(raw["each"])
        W = over(B, same)
        was = rates(W)
        # (Beside it only what both have.)
        both = rates(over(raw, same))
    order = sorted((n for n in now if not only or n in only), key=lambda n: -now[n]["score"])
    raw["moments"].sort(key=lambda m: (order.index(m["bug"]), -(m["eyes"] > 0), -m["sev"]))
    json.dump(dict(rates=now, **raw), open(os.path.join(a.out, "bugs.json"), "w"))
    with open(os.path.join(a.out, "moments.tsv"), "w") as f:
        f.write("bug\tpart\tms\tclock\tmen\teyes\tlearned\tnote\n")
        for m in raw["moments"]:
            f.write(f"{m['bug']}\t{m['part']}\t{m['ms']}\t{m['clock']}\t{','.join(map(str, m['men']))}\t{m['eyes']}\t{m['learned']}\t{m['note']}\n")
    first = {}
    for m in raw["moments"]:
        first.setdefault(m["bug"], m)
    L = [
        f"{R['minutes']:.0f} minutes of play as drawn, {R['games']:.1f} games' worth, {R['parts']} parts."
        + (f" Before: {a.base}, over the {W['parts']} parts both have." if W else ""),
        "",
        "| # | What goes wrong | a game | real games | in view | bad | score |" + (" before > now |" if was else "") + " worst | look first |",
        "|---|---|---|---|---|---|---|" + ("---|" if was else "") + "---|---|",
    ]
    for k, n in enumerate([n for n in order if not unseen(n, R)], 1):
        r, w = now[n], first.get(n)
        L.append(
            f"| {k} | {r['title']} (`{n}`) | {r['n']:.1f} | {'' if r['real'] is None else round(r['real'], 1)} | {r['seen']:.1f} | {r['bad']} | {r['score']:.0f} |"
            + (before(None if unseen(n, W) or n not in B["rates"] else was.get(n), both.get(n), W["games"]) if was else "")
            + (f" {w['part']} {w['clock']}: {w['note']} |" if w else " |")
            + f" {'OWNED: ' + owners[n] + '. ' if n in owners else ''}{r['cause']} |"
        )
    L += ["", "## The worst moments, whatever goes wrong in them", "", "| Where | clock | score | what, and to how many men | men |", "|---|---|---|---|---|"]
    for w in worst(raw["moments"], now):
        men = Counter(p for x in w["inside"] for p in x["men"])
        L.append(
            f"| {w['part']}:{w['ms']} | {w['inside'][0]['clock']} | {w['score']:.0f} | "
            + ", ".join(f"{k} {len(v)}" for k, v in sorted(w["kinds"].items(), key=lambda q: -max(q[1])))
            + ("" if any(x["eyes"] for x in w["inside"]) else " (run past fast, unless he watches whole possessions)")
            + f" | {','.join(str(p) for p, _ in men.most_common(8))} |"
        )
    if not only:
        rows = beside(R)
        old = {(r["name"], r["how"]): r for r in beside(W)} if W else {}
        L += [
            "",
            "## How the game flows, beside the NBA's",
            "",
            "Off = how far our average is from theirs, in their own spread. Only what is surely off and outside every one of their 21 games.",
            "",
            "| Measure | split | ours | NBA | off |" + (" before |" if W else "") + " ours 10/50/90 | NBA 10/50/90 |",
            "|---|---|---|---|---|" + ("---|" if W else "") + "---|---|",
        ]
        for r in rows:
            if r["sure"] > 3 and r["out"]:
                o = old.get((r["name"], r["how"]))
                L.append(
                    f"| {r['name']} | {r['how']} | {r['ours']:.2f} | {r['nba']:.2f} | {r['off']:+.2f} |"
                    + (f" {o['ours']:.2f} |" if o else " - |" if W else "")
                    + f" {' / '.join(map(str, r['q']))} | {' / '.join(map(str, r['nba_q']))} |"
                )
    if R["errors"]:
        L += ["", f"{len(R['errors'])} frames could not be drawn: {R['errors'][0][:200]}"]
    text = "\n".join(L) + "\n"
    open(os.path.join(a.out, "list.md"), "w").write(text)
    print(text)


if __name__ == "__main__":
    sys.exit(main())
