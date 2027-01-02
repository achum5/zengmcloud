# THE GAME CLOCK ON SCREEN, read off clocks.ts's parts: how often and how long it
# creeps (under three quarters of real speed) or hurries (over 1.3 times) with the
# ball live, between which lines of the play-by-play, and the worst of it.
#
#   python3 clocks.py DIR [WORST]     DIR: clocks.ts's .jsonl files
import glob
import json
import re
import sys
from collections import Counter

import numpy as np

STEP = 0.1  # [s] between two readings
LEAST = 8  # readings in a row
short = lambda s: re.sub("(AtRim|LowPost|MidRange|Tp|PutBack|TipIn)", "", s or "?")


def spells(part):
    c = np.array([np.nan if x is None else x for x in part["clock"]], float)
    t = part["from"] + np.arange(len(c)) * STEP * 1000
    rate = -np.diff(c) / STEP
    rate[(rate < 0) | (rate > 10)] = np.nan
    lines = [b for b in part["beats"] if isinstance(b.get("clock"), (int, float))]
    out = []
    for kind, off in (("creeps", (rate > 0.02) & (rate < 0.75)), ("hurries", (rate > 1.3) & (rate < 6))):
        i = 0
        while i < len(off):
            j = i
            while j < len(off) and off[j]:
                j += 1
            if j - i >= LEAST:
                a = next((b for b in reversed(lines) if b["at"] <= t[i] + 150), None)
                b = next((b for b in lines if b["at"] > t[i] + 150), None)
                out.append({
                    "kind": kind, "secs": (j - i) * STEP, "rate": float(np.nanmean(rate[i:j])),
                    "at": f"{part['game']}_{part['part']}:{int(t[i])}", "clock": c[i],
                    "between": f"{short(a and a['type'])} > {short(b and b['type'])}",
                    "sim": a["clock"] - b["clock"] if a and b else np.nan,
                    "shown": (b["at"] - a["at"]) / 1000 if a and b else np.nan,
                })
            i = max(j, i + 1)
    return out, float(np.nansum(rate)) * STEP


if __name__ == "__main__":
    parts = [json.loads(l) for f in sorted(glob.glob(sys.argv[1] + "/*.jsonl")) for l in open(f)]
    worst = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    all_, played = [], 0.0
    for p in parts:
        if len(p["clock"]) > 30:
            s, secs = spells(p)
            all_ += s
            played += secs
    games = played / 2880
    print(f"{len(parts)} parts, {games:.2f} games of clock")
    for kind in ("creeps", "hurries"):
        s = [x for x in all_ if x["kind"] == kind]
        print(f"{kind} {len(s) / games:.1f} times a game, {sum(x['secs'] for x in s) / games:.1f} s")
        print("  ", ", ".join(f"{k} {n}" for k, n in Counter(x["between"] for x in s).most_common(10)))
        for x in sorted(s, key=lambda x: -x["secs"] * abs(np.log(x["rate"])))[:worst]:
            print("   {at} at {clock:.1f}: {secs:.1f} s at {rate:.2f}, {between}, the sim {sim:.1f} s, shown {shown:.1f}".format(**x))
