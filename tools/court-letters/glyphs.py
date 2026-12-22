# THE LETTERING ON FLOORS (src/ui/views/LiveGame/courtArt/letters.data.ts):
# fonts (Google Fonts', SIL Open Font License) as outlines, a capital 100
# high.
#   python glyphs.py folder-of-ttfs out.json   (fonttools)
import json, sys
from fontTools.ttLib import TTFont
from fontTools.pens.basePen import BasePen
from fontTools.pens.boundsPen import BoundsPen

F = dict(
    slab="alfa-slab-one",
    tall="anton",
    round="titan-one",
    comic="bangers",
    stencil="black-ops-one",
    wide="archivo-black",
    sign="bungee",
    racing="racing-sans-one",
    tech="orbitron",
    square="russo-one",
    western="rye",
    roman="cinzel",
    didone="abril-fatface",
    script="lobster",
    blackletter="pirata-one",
    deco="limelight",
    creepy="creepster",
    neon="monoton",
    ultra="holtwood-one-sc",
)
UP = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-'&"
LOW = "abcdefghijklmnopqrstuvwxyz"


class P(BasePen):
    def __init__(s, gs, k):
        super().__init__(gs)
        s.k = k
        s.o = []
        s.c = (0, 0)
        s.last = ""

    def p(s, pt):
        return (round(pt[0] * s.k), round(-pt[1] * s.k))

    def add(s, cmd, pts):
        a = []
        for q in pts:
            a += [q[0] - s.c[0], q[1] - s.c[1]]
        t = ""
        for i, v in enumerate(a):
            v = str(v)
            t += v if (i == 0 and cmd != s.last) or v[0] == "-" else " " + v
        s.o.append((cmd if cmd != s.last else "") + t)
        s.last = cmd if cmd != "m" else "m!"
        s.c = pts[-1]

    def _moveTo(s, p):
        q = s.p(p)
        s.last = ""
        s.add("m", [q])
        s.st = q

    def _lineTo(s, p):
        q = s.p(p)
        if q != s.c:
            s.add("l", [q])

    def _curveToOne(s, a, b, c):
        s.add("c", [s.p(a), s.p(b), s.p(c)])

    def _qCurveToOne(s, a, b):
        if s.p(b) != s.c:
            s.add("q", [s.p(a), s.p(b)])

    def _closePath(s):
        s.o.append("z")
        s.last = ""
        s.c = s.st


out = {}
for n, f in F.items():
    t = TTFont(f"{sys.argv[1]}/{f}.ttf")
    gs = t.getGlyphSet()
    cm = t.getBestCmap()
    b = BoundsPen(gs)
    gs[cm[ord("H")]].draw(b)
    cap = b.bounds[3] - b.bounds[1]
    k = 100 / cap
    g = {}
    for ch in UP + (LOW if n in ("script", "blackletter") else ""):
        if ord(ch) not in cm:
            print(n, "no", ch)
            continue
        p = P(gs, k)
        gs[cm[ord(ch)]].draw(p)
        g[ch] = [round(gs[cm[ord(ch)]].width * k), "".join(p.o)]
    out[n] = g
    print(n, len(json.dumps(g)))
json.dump(out, open(sys.argv[2], "w"), separators=(",", ":"))
