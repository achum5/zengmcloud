# THE SMILE LINES (faces.js's 4 - see crease.py, README.md): each his
# nasolabial fold, as faces.js draws it beside the corner of his mouth -
# his cheek rolled out over it, high, sharp at the line, falling away
# broad toward his ear; the side to his lip a little. Sculpted where
# faces.js puts the first (his right, the drawing's left: his cheek to -x);
# faces.js's own transform mirrors it for the second and sizes both.
from crease import Crease, strokes

PART = "smileLine"
HEAD = {"paint": "skin", "rest": "face", "replaces": []}

CHEEK = dict(up=(-1, 0), H=4.2, W=15.0, Hd=0.5, Wd=3.0, cut=1.6, end=8, dark=0.36, dw=3.0, G=2.4, cg=2.2)
IDS = {
    # Round, down from his nose's wing.
    "line1": CHEEK,
    # In two straight runs, a corner between them.
    "line2": dict(CHEEK, end=6),
    # A round bracket.
    "line3": CHEEK,
    # Short, a corner in it.
    "line4": dict(CHEEK, H=4.2, W=12.0, end=6),
}


def crease(id, tr):
    s = IDS[id]
    return Crease([(q, s) for q in strokes(tr)])
