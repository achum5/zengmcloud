# THE SMILE LINES (faces.js's 4 - see crease.py, README.md): each his
# nasolabial fold, beside the corner of his mouth where faces.js draws it -
# at rest, as it is on a man not smiling: his cheek a little fuller over
# it, falling away broad toward his ear, a soft shade along it - no line
# cut in him (a line there is a smile's: see faceRig.ts RIG_FOLD_GLSL).
# Sculpted where faces.js puts the first (his right, the drawing's left: his
# cheek to -x); faces.js's own transform mirrors it for the second and
# sizes both.
from crease import Crease, strokes

PART = "smileLine"
HEAD = {"paint": "skin", "rest": "face", "replaces": []}

CHEEK = dict(up=(-1, 0), H=1.7, W=17.0, Hd=0.3, Wd=6.0, cut=4.5, end=9, dark=0.05, dw=6.0, G=0.35, cg=5.0, nick=0.25)
IDS = {
    # Round, down from his nose's wing.
    "line1": CHEEK,
    # In two straight runs, a corner between them.
    "line2": dict(CHEEK, end=6),
    # A round bracket.
    "line3": CHEEK,
    # Short, a corner in it.
    "line4": dict(CHEEK, W=13.0, end=6),
}


def crease(id, tr):
    s = IDS[id]
    return Crease([(q, s) for q in strokes(tr)])
