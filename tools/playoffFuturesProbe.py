"""Scores src/worker/core/sportsbook/playoffFuturesProbe.test.ts output.

    python3 tools/playoffFuturesProbe.py before.jsonl [after.jsonl]

1. Elimination nights: a team that must win tonight to stay alive can never be
   a better title or conference bet than tonight's game. Each such team's fair
   (de-vigged) title and conference chances against its fair moneyline.
2. The series markets graded on what happened: the conference market in the
   conference finals and the title market in the Finals are each one series,
   every night of it.
3. The whole title board, every playoff night, against the champion.
"""

import json
import math
import sys


def implied(odds):
    return -odds / (-odds + 100) if odds < 0 else 100 / (odds + 100)


def fair(rows):
    total = sum(implied(o) for _, o in rows)
    return {tid: implied(o) / total for tid, o in rows} if total > 0 else {}


def score(path):
    runs = [json.loads(line) for line in open(path) if line.strip()]
    elim = []
    series_ll = []
    title_ll = []
    ms = []
    for run in runs:
        best_of = run["numGamesPlayoffSeries"]
        num_rounds = len(best_of)
        results = run["results"]
        winners = {}
        for rnd, matchups in enumerate(results):
            need = math.ceil(best_of[rnd] / 2)
            for h, hw, a, aw in matchups:
                winners[(rnd, h)] = h if hw >= need else a
                if a >= 0:
                    winners[(rnd, a)] = h if hw >= need else a
        champion = winners.get((num_rounds - 1, results[-1][0][0]))
        for night in run["nights"]:
            ms.append(night["ms"])
            rnd = night["round"]
            if rnd < 0:
                continue
            need = math.ceil(best_of[rnd] / 2)
            title = fair(night["title"])
            confs = {cid: fair(rows) for cid, rows in night["conf"]}
            conf_of = {}
            for cid, probs in confs.items():
                for tid in probs:
                    conf_of[tid] = probs[tid]
            ml = {}
            for h, a, mh, ma, _ in night["games"]:
                ph, pa = implied(mh), implied(ma)
                ml[h] = ph / (ph + pa)
                ml[a] = pa / (ph + pa)
            for h, hw, a, aw, _ in night["series"]:
                if a < 0 or hw >= need or aw >= need:
                    continue
                for tid, opp_won in ((h, aw), (a, hw)):
                    if opp_won == need - 1 and tid in ml:
                        if tid in title:
                            elim.append(("title", title[tid] - ml[tid]))
                        if tid in conf_of:
                            elim.append(("conf", conf_of[tid] - ml[tid]))
            if champion is not None and champion in title:
                title_ll.append(-math.log(max(1e-4, title[champion])))
            # One-series markets.
            if rnd == num_rounds - 1 and len(title) == 2:
                for tid, p in title.items():
                    if winners.get((rnd, tid)) == tid:
                        series_ll.append(-math.log(max(1e-4, p)))
            if rnd == num_rounds - 2:
                for cid, probs in confs.items():
                    if len(probs) == 2:
                        for tid, p in probs.items():
                            if winners.get((rnd, tid)) == tid:
                                series_ll.append(-math.log(max(1e-4, p)))
    return {
        "runs": len(runs),
        "elim": elim,
        "series_ll": series_ll,
        "title_ll": title_ll,
        "ms": ms,
    }


def paired(path):
    """Old and new series prices on the same nights, graded on the results."""
    rows = []
    for line in open(path):
        if not line.strip():
            continue
        run = json.loads(line)
        best_of = run["numGamesPlayoffSeries"]
        advanced = {}
        for rnd, matchups in enumerate(run["results"]):
            need = math.ceil(best_of[rnd] / 2)
            for h, hw, a, aw in matchups:
                advanced[(rnd, h, a)] = hw >= need
        for night in run["nights"]:
            rnd = night["round"]
            if rnd < 0:
                continue
            need = math.ceil(best_of[rnd] / 2)
            ml = {}
            for h, a, mh, ma, _ in night["games"]:
                ph, pa = implied(mh), implied(ma)
                ml[h] = ph / (ph + pa)
                ml[a] = pa / (ph + pa)
            for h, a, hw, aw, p_old, p_new in night.get("paired", []):
                if hw >= need or aw >= need or (rnd, h, a) not in advanced:
                    continue
                won = advanced[(rnd, h, a)]
                tonight = None
                if h in ml and aw == need - 1:
                    tonight = ("home", ml[h])
                elif a in ml and hw == need - 1:
                    tonight = ("away", ml[a])
                rows.append((p_old, p_new, won, tonight))
    if not rows:
        return

    def ll(i):
        return sum(
            -math.log(min(1 - 1e-4, max(1e-4, r[i] if r[2] else 1 - r[i])))
            for r in rows
        ) / len(rows)

    def brier(i):
        return sum((r[i] - (1 if r[2] else 0)) ** 2 for r in rows) / len(rows)

    print(
        f"  paired series nights: {len(rows)}; log loss old {ll(0):.4f} new {ll(1):.4f};"
        f" Brier old {brier(0):.4f} new {brier(1):.4f}"
    )
    moved = [r for r in rows if abs(r[0] - r[1]) > 0.05]
    if moved:
        sub_old = sum(
            -math.log(min(1 - 1e-4, max(1e-4, r[0] if r[2] else 1 - r[0])))
            for r in moved
        ) / len(moved)
        sub_new = sum(
            -math.log(min(1 - 1e-4, max(1e-4, r[1] if r[2] else 1 - r[1])))
            for r in moved
        ) / len(moved)
        print(
            f"  nights the two differ by >5 pts: {len(moved)}; log loss old"
            f" {sub_old:.4f} new {sub_new:.4f}"
        )
    for label, i in (("old", 0), ("new", 1)):
        excess = []
        for r in rows:
            if r[3] is None:
                continue
            side, p_ml = r[3]
            p = r[i] if side == "home" else 1 - r[i]
            excess.append(p - p_ml)
        if excess:
            bad = [x for x in excess if x > 0.01]
            print(
                f"  {label}: facing elimination {len(excess)} times, series price"
                f" better than tonight's game {len(bad)} times"
                f" (worst +{max(excess) * 100:.1f} pts)"
            )


def report(path):
    s = score(path)
    elim = [x for _, x in s["elim"]]
    over = [x for x in elim if x > 0.01]
    print(f"{path}: {s['runs']} postseasons")
    if elim:
        print(
            f"  elimination nights: {len(elim)} futures quotes, {len(over)} better"
            f" than tonight's game by >1 pt (worst +{max(elim) * 100:.1f} pts,"
            f" mean excess of those {sum(over) / max(1, len(over)) * 100:.1f} pts)"
        )
    if s["series_ll"]:
        print(
            f"  series markets: log loss {sum(s['series_ll']) / len(s['series_ll']):.4f}"
            f" over {len(s['series_ll'])} nights"
        )
    if s["title_ll"]:
        print(
            f"  title board: log loss {sum(s['title_ll']) / len(s['title_ll']):.4f}"
            f" over {len(s['title_ll'])} nights"
        )
    if s["ms"]:
        srt = sorted(s["ms"])
        print(
            f"  board time: median {srt[len(srt) // 2]} ms, max {srt[-1]} ms"
        )


for p in sys.argv[1:]:
    report(p)
    paired(p)
