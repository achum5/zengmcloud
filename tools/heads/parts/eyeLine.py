# THE EYE LINES (faces.js's 6 - see crease.py, README.md): each the crease
# it is drawn as, both sides of his face (faces.js draws both in one): the
# frown lines between his brows (line1), crow's feet at the outer corners
# of his eyes (line2), the bags under his eyes - the skin over each line
# puffed up out of it, the cheek under it a little (line3, line4, line5),
# the fold of his brow down over his lids (line6).
from crease import Crease, strokes

PART = "eyeLine"
# (Skin, the drawing's lines on it where it faces ahead; standing out of
# the face's own shape; none of the face's own relief left off.)
HEAD = {"paint": "skin", "rest": "face", "replaces": []}

# Each line: `up` the side rolled up most (toward his eye over a bag: up
# the face), H how high (faces.js units), W how wide, Hd and Wd the other
# side; `cut` half its valley's width, `end` how far it fades in from each
# end, `dark` how dark down in it.
IDS = {
    # Between his brows: two frown lines, the skin bunched a little either
    # side.
    "line1": dict(H=1.0, W=4.5, cut=1.3, end=5, dark=0.3, dw=2.2, G=2.2, cg=1.9),
    # Crow's feet: fine, short.
    "line2": dict(H=1.0, W=2.6, cut=0.9, end=3, dark=0.36, dw=1.9, G=1.4, cg=1.6),
    # Under each eye toward his nose (a tear trough): the bag over it soft.
    "line3": dict(up=(0, -1), H=2.4, W=8.0, Hd=0.6, Wd=3.0, cut=1.3, end=8, dark=0.34, dw=2.6, G=1.4, cg=2.2),
    # Under each eye, round: a bag over it.
    "line4": dict(up=(0, -1), H=3.6, W=8.5, Hd=0.6, Wd=3.0, cut=1.3, end=9, dark=0.34, dw=2.6, G=1.4, cg=2.2),
    # Lower, arched: his cheek's top edge, the bag over it.
    "line5": dict(up=(0, -1), H=3.4, W=8.5, Hd=0.6, Wd=3.0, cut=1.3, end=9, dark=0.34, dw=2.6, G=1.4, cg=2.2),
    # Over each eye: his brow's skin folded down over his lid.
    "line6": dict(up=(0, -1), H=3.0, W=6.0, Hd=0.8, Wd=3.0, cut=1.2, end=8, dark=0.32, dw=2.4, G=1.2, cg=2.0),
}


def crease(id, tr):
    s = IDS[id]
    return Crease([(q, s) for q in strokes(tr)])
