"""Grade college probe runs (src/test/college/collegeProbe.test.ts) against
real Division I men's basketball.

python3 -I tools/collegeProbe.py out1.jsonl [out2.jsonl ...]

Real reference points (1985-2025 tournaments unless noted):
  1 v 16 .988, 2 v 15 .93, 3 v 14 .85, 4 v 13 .79, 5 v 12 .644, 6 v 11 .61,
  7 v 10 .61, 8 v 9 .49; champions are 1 seeds about 65% of the time;
  about 6-7 different champions a decade.
"""

import json
import math
import statistics as st
import sys
from collections import Counter, defaultdict

REAL_SEED = {1: .988, 2: .93, 3: .85, 4: .79, 5: .644, 6: .61, 7: .61, 8: .49}


def line(seed):
    return (seed - 1) // 4 + 1


def corr(a, b):
    if len(a) < 3:
        return float("nan")
    ma, mb = st.mean(a), st.mean(b)
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if va == 0 or vb == 0:
        return float("nan")
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / math.sqrt(va * vb)


def load(path):
    return [json.loads(l) for l in open(path) if l.strip()]


def grade(seasons, label):
    print(f"\n=== {label}: {len(seasons)} seasons ===")
    secs = [s["secs"] for s in seasons]
    print(f"sim time a season: median {st.median(secs):.0f}s")

    # First round by seed line.
    wins = Counter()
    games = Counter()
    champ_lines = Counter()
    champs = []
    ff_tiers = Counter()
    for s in seasons:
        tier = {t["tid"]: t["tier"] for t in s["teams"]}
        rounds = defaultdict(list)
        for b in s["bracket"]:
            rounds[b["round"]].append(b)
        for b in rounds[0]:
            hi, lo = line(b["hs"]), line(b["as"])
            fav_won = b["hw"] if b["hs"] < b["as"] else not b["hw"]
            key = min(hi, lo)
            games[key] += 1
            wins[key] += fav_won
        last = max(rounds) if rounds else None
        if last is not None and rounds[last]:
            b = rounds[last][0]
            tid, seed = (b["htid"], b["hs"]) if b["hw"] else (b["atid"], b["as"])
            champs.append(tid)
            champ_lines[line(seed)] += 1
        if last is not None and last - 1 in rounds:
            for b in rounds[last - 1]:
                ff_tiers[tier[b["htid"]]] += 1
                ff_tiers[tier[b["atid"]]] += 1
    print("first round, favourite's win rate by seed line (real):")
    print("  " + "  ".join(
        f"{k}v{17-k} {wins[k]/games[k]:.2f}({REAL_SEED[k]:.2f})"
        for k in sorted(games) if k in REAL_SEED))
    n = len(champs)
    print(f"champion seed lines: " + ", ".join(
        f"{k}: {v/n:.0%}" for k, v in sorted(champ_lines.items())))
    decades = [champs[i:i + 10] for i in range(0, len(champs) - 9, 10)]
    if decades:
        print("different champions per 10 seasons: " +
              ", ".join(str(len(set(d))) for d in decades))
    tot = sum(ff_tiers.values())
    print("Final Four teams by conference tier (1 power .. 4 low): " +
          ", ".join(f"{k}: {v/tot:.0%}" for k, v in sorted(ff_tiers.items())))

    # Prestige over time.
    first = {t["tid"]: t["prestige"] for t in seasons[0]["teams"]}
    print("prestige: corr with season 1 / top-25 of season 1 still top-25 / "
          "mean by tier")
    top25_0 = set(sorted(first, key=lambda k: -first[k])[:25])
    for i in [0, 4, 9, 14, 19, 49, 99]:
        if i >= len(seasons):
            continue
        cur = {t["tid"]: t["prestige"] for t in seasons[i]["teams"]}
        tids = list(first)
        c = corr([first[k] for k in tids], [cur[k] for k in tids])
        top25 = set(sorted(cur, key=lambda k: -cur[k])[:25])
        tiers = defaultdict(list)
        for t in seasons[i]["teams"]:
            tiers[t["tier"]].append(t["prestige"])
        print(f"  season {i+1:3}: corr {c:.2f}, kept {len(top25 & top25_0):2}/25, "
              + " ".join(f"T{k} {st.mean(v):.0f}" for k, v in sorted(tiers.items()))
              + f", max {max(cur.values()):.0f} min {min(cur.values()):.0f}")

    # Win spread and carry-over.
    sd = []
    yoy = []
    for a, b in zip(seasons, seasons[1:]):
        wa = {t["tid"]: t["won"] / max(1, t["won"] + t["lost"]) for t in a["teams"]}
        wb = {t["tid"]: t["won"] / max(1, t["won"] + t["lost"]) for t in b["teams"]}
        sd.append(st.pstdev(wa.values()))
        k = list(wa)
        yoy.append(corr([wa[x] for x in k], [wb[x] for x in k]))
    if sd:
        print(f"win% SD {st.mean(sd):.3f} (real ~.17), next-season win% corr "
              f"{st.mean(yoy):.2f} (real ~.6-.7)")

    # Talent level and departures.
    for i in [0, 4, 9, 14, 19, 49, 99]:
        if i >= len(seasons):
            continue
        s = seasons[i]
        o = s["allOvr"]
        e = s["exits"]
        yrs = Counter(e["draftYears"])
        top8 = defaultdict(list)
        for t in s["teams"]:
            top8[t["tier"]].append(t["top8"])
        print(f"  season {i+1:3}: players {o['n']} top {o['top']} p1 {o['p1']} "
              f"p10 {o['p10']} p50 {o['p50']} | draft {e['draft']} "
              f"(yr1 {yrs[1]}, yr2 {yrs[2]}, yr3 {yrs[3]}, yr4+ "
              f"{sum(v for k, v in yrs.items() if k >= 4)}) grads {e['graduated']} | "
              "top8 ovr " + " ".join(f"T{k} {st.mean(v):.1f}" for k, v in sorted(top8.items())))

    # Box score.
    pts = []
    tpr = []
    ftp = []
    for s in seasons:
        T = s["totals"]
        pts.append(T["pts"] / T["gp"])
        tpr.append(T["tpa"] / T["fga"])
        ftp.append(T["ft"] / T["fta"])
    print(f"per team-game: pts {st.mean(pts):.1f} (real ~73-74), 3PA share "
          f"{st.mean(tpr):.3f} (real ~.39), FT% {st.mean(ftp):.3f} (real ~.72)")


if __name__ == "__main__":
    for path in sys.argv[1:]:
        grade(load(path), path)
