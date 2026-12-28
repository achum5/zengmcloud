#!/usr/bin/env python3
"""A real man's whole move out of the film library, as numbers an act of ours is
made of (see src/ui/views/LiveGame/court3d/filmed.ts).

    python3 tools/court3d-film/filmed.py tools/court3d-film/shots.json

The list says which: `out` the file to write, `as` what it is called in there, and
`moves`, each a name and either `take` (one of the library's whole shots: from so
many frames before he lets it go to so many after he is down) or `film` (its frames,
first and last, the library's own, and `at`, what happens at which of them). `mirror`:
the other way round, a left-hander's to have him right-handed as all of ours are
written. Needs numpy, and nothing but the library itself.
"""
import base64, gzip, json, math, os, re, struct, sys
import numpy as np

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../..")
LIBRARY = os.path.join(ROOT, "public/img/moves/motion.bin")
SAID = "legs lean twist tilt hipN kneeN hipF kneeF wideN wideF spinN spinF toeN toeF shN elN abN wrN shF elF abF wrF elbowN elbowF hips swayF swayS hipTilt kneeOutN kneeOutF sideBend neckOn neckBy".split()
# Which of them an act has, how much one of each is - and how far round to his left
# of the way to the hoop he faces.
HAS = "legs lean twist tilt hipN kneeN hipF kneeF wideN wideF spinN spinF toeN toeF shN elN abN shF elF abF elbowN elbowF hipTilt sideBend neckOn neckBy".split()
ONE = [1.5 if h.startswith(("sh", "el", "ab")) else 0.02 if h.startswith(("wide", "toe")) else 1 for h in HAS] + [1]


OPEN = 32


class Library:
    def __init__(self, path):
        b = gzip.open(path).read()
        h = struct.unpack("<I", b[:4])[0]
        self.head = head = json.loads(b[4 : 4 + h])
        self.n = n = head["n"]
        long = head["long"]
        self.first = np.cumsum([0] + long[:-1])
        o = 4 + h
        say = np.frombuffer(b, np.int8, n * 33, o).astype(int).reshape(33, n).T.copy()
        for a, l in zip(self.first, long):
            say[a : a + l] = np.cumsum(say[a : a + l], 0).astype(np.int8)
        self.say = np.array(head["mid"]) + say * np.array(head["say"])
        # (Past his feet, his lows, his going and how he is told.)
        o += n * (33 + 20 + 2 + head["kf"] + head["kq"])
        self.face = np.frombuffer(b, np.int8, n, o + 6 * n) * 1.5


MIRROR = [
    SAID.index(s[:-1] + "F" if s.endswith("N") else s[:-1] + "N" if s.endswith("F") and s != "swayF" else s)
    for s in SAID
]
OTHER = np.array([-1 if re.match("legs|twist|tilt|spin|swayS|hipTilt|sideBend|kneeOut|neckBy", s) else 1 for s in SAID])


def move(lib, m):
    if "take" in m:
        t = lib.head["takes"][m["take"]]
        a = max(t["a"], math.floor(t["go"]) - m.get("before", 13))
        b = min(t["b"], math.ceil(t["land"]) + m.get("after", 4))
        turn = np.degrees(t["yaw"][a - t["a"] : b + 1 - t["a"]])
        at = {k: t[k] - a for k in ("off", "go", "land")}
        left = t["hand"] == "L"
    else:
        a, b = m["film"]
        turn = lib.face[a : b + 1]
        at = {k: v - a for k, v in m["at"].items()}
        left = m.get("mirror", False)
    say = lib.say[a : b + 1].copy()
    if left:
        say = say[:, MIRROR] * OTHER
        turn = -turn
    # (He lets it go with his arm all but straight: told by eye to a frame at best, so
    # as his elbow opens to OPEN, if that is a frame or so from there.)
    if "go" in at:
        el = say[:, SAID.index("elN")]
        g = at["go"]
        near = [g + d / 10 for d in range(-10, 16) if g + d / 10 <= len(el) - 1]
        opened = [j for j in near if np.interp(j, range(len(el)), el) <= OPEN]
        at["go"] = opened[0] if opened else near[-1]
    # (Down into his legs the furthest, before he lets it go.)
    if "go" in at:
        g = int(round(at["go"]))
        knee = (say[:, SAID.index("kneeN")] + say[:, SAID.index("kneeF")]) / 2
        at["dip"] = max(0, g - 10) + int(np.argmax(knee[max(0, g - 10) : max(1, g - 1)]))
    # (An elbow so far out is so far out whichever its sign, and from one to the other is
    # not by way of none.)
    for h in ("elbowN", "elbowF"):
        say[:, SAID.index(h)] = np.abs(say[:, SAID.index(h)])
    all_ = np.column_stack([say[:, [SAID.index(h) for h in HAS]], turn])
    q = np.clip(np.round(all_ / ONE), -127, 127).astype(np.int8)
    return {"n": len(q), "at": {k: round(float(v), 1) for k, v in at.items()}, "q": base64.b64encode(q.tobytes()).decode()}


def main(spec):
    lib = Library(LIBRARY)
    s = json.load(open(spec))
    out = [
        "// Written by tools/court3d-film/filmed.py (see its README): do not edit.",
        'import type { FilmedMove } from "./filmed.ts";',
        "",
        f"export const {s['as']} = {{",
    ]
    for name, m in s["moves"].items():
        r = move(lib, m)
        at = ", ".join(f"{k}: {v:g}" for k, v in r["at"].items())
        out.append(f"\t{name}: {{\n\t\tn: {r['n']},\n\t\tat: {{ {at} }},\n\t\tq: \"{r['q']}\",\n\t}},")
    out.append("} satisfies Record<string, FilmedMove>;\n")
    path = os.path.join(ROOT, s["out"])
    open(path, "w").write("\n".join(out))
    print(path, os.path.getsize(path), "bytes,", len(s["moves"]), "moves")


if __name__ == "__main__":
    main(sys.argv[1])
