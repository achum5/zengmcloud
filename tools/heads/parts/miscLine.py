# THE OTHER LINES (faces.js's 10 - see crease.py, README.md): the crease
# over his chin, a cleft chin, the frown line between his brows, his
# forehead's lines (the skin rolled between them) - each the crease it is
# drawn as; and his cheeks' color (blush, freckles): the round of his
# cheeks under it, the color itself painted as faces.js draws it.
import numpy as np

from crease import Crease, strokes

PART = "miscLine"
HEAD = {"paint": "skin", "rest": "face", "replaces": []}

FOREHEAD = dict(up=(0, -1), H=1.5, W=6.5, Hd=0.5, Wd=3.5, cut=1.4, end=10, dark=0.24, dw=2.6, G=1.6, cg=2.0)
FROWN = dict(H=1.0, W=4.5, cut=1.3, end=5, dark=0.3, dw=2.2, G=2.2, cg=1.9)
# (His cheeks under blush: as faces.js draws it, round its middle.)
CHEEKS = [((129.2, 372.5), (36.0, 29.0), 4.5), ((271.8, 372.5), (36.0, 29.0), 4.5)]


def cheeks_round(tr):
    """His cheeks, round what is drawn on each (freckles)."""
    pts = np.concatenate([q for q in strokes(tr)])
    out = []
    for side in (pts[:, 0] < 200, pts[:, 0] >= 200):
        c = pts[side].mean(axis=0)
        out.append(((float(c[0]), float(c[1])), (36.0, 29.0), 4.5))
    return out


IDS = {
    # Over his chin: its pad rolled up under the line.
    "chin1": dict(
        line=dict(up=(0, 1), H=3.0, W=8.0, Hd=0.6, Wd=3.0, cut=1.4, end=7, dark=0.26, dw=2.4, G=1.6, cg=2.2),
        pad=[((200, 477), (24, 13), 4.5)],
    ),
    # A cleft chin: its pad split down the middle.
    "chin2": dict(
        line=dict(H=1.2, W=4.0, cut=1.6, end=3, dark=0.26, G=1.8, cg=2.6),
        pad=[((200, 476), (25, 14), 4.8)],
    ),
    # The frown line between his brows.
    "forehead1": dict(line=FROWN),
    # His forehead's lines: two rows; the lower; the upper; and both with
    # the frown line.
    "forehead2": dict(line=FOREHEAD),
    "forehead3": dict(line=FOREHEAD),
    "forehead4": dict(line=FOREHEAD),
    "forehead5": dict(line=FOREHEAD, first=FROWN),
}


def crease(id, tr):
    s = IDS[id]
    qs = strokes(tr)
    lines = [(q, s["first"] if i == 0 and "first" in s else s["line"]) for i, q in enumerate(qs)]
    return Crease(lines, s.get("pad", ()))
