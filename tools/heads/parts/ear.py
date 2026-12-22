# THE EARS (faces.js's 3 - see cut.py): the sculpted man's own ear - its
# helix rolled over from in front of it round to its lobe, the antihelix and
# its fork, the bowl in it, the tragus over its canal - each drawing's a
# little its own. Laid on him by headGeo.ts earMeshes, not by faces.js's own
# transform: kept as mm of him - back from his ear canal, down from its top,
# out from the side of his head.
import cut
import numpy as np

man = cut.man
PART = "ear"
HEAD = {"paint": "skin", "rest": "ear", "replaces": []}
# (Fewer than the grids they were.)
TRACED = False
LODS = [1700, 420, 150, 48]
# EACH: how deep front to back, how big its lobe, how full its top, how far
# it stands out, of the sculpt's.
IDS = {
    "ear1": dict(deep=1.0, lobe=1.0, top=1.0, out=1.0),
    "ear2": dict(deep=0.9, lobe=0.8, top=0.95, out=0.92),
    "ear3": dict(deep=1.02, lobe=1.25, top=1.08, out=1.1),
}
TOP, FOOT = 101.5, 163.0
kept = {}


def his():
    if not kept:
        v, t = cut.whole()
        g = cut.grid()
        c = v[t].mean(1)
        u, f = cut.pieces(v, t[man.ear_faces(v, t) & (c[:, 0] > 0)])
        s = cut.shade_of(v, t, u)
        p = v[u]
        out = p[:, 0] - np.interp(p[:, 1], np.arange(man.CHIN + 1), g["edge"])
        d = cut.from_edge(man.EAR, p[:, 2], p[:, 1])
        # (No part of it in the side of his head, as the game has that, flat:
        # its bowl on top of it, shallow, as dark as it is deep; the skin
        # round it down into his head, no edge to it.)
        floor = 2.6 + (out - 2.6) * 0.1
        deep = man.smooth((d - 1) / 2.5)
        out = np.where(out < 2.6, out + (floor - out) * deep, out)
        out = out - 4.0 * man.smooth((p[:, 1] - 160.8) / 1.6)
        out = out - 4.0 * (1 - man.smooth(d / 2.8)) * (1 - man.smooth((out - 3) / 3))
        z, y = cut.trimmed(p[:, 2], p[:, 1], f, man.EAR)
        kept["ear"] = np.c_[-z, y, out], f, np.clip(s * cut.SHADE, 0, 1)
    return kept["ear"]


def build(id, tr):
    k = IDS[id]
    p, f, shade = his()
    back, y, out = p.T.copy()
    v = (y - TOP) / (FOOT - TOP)
    low = man.smooth((v - 0.68) / 0.25)
    high = 1 - man.smooth((v - 0.1) / 0.4)
    back = back * k["deep"] * (1 + (k["lobe"] - 1) * 0.6 * low + (k["top"] - 1) * high)
    y = TOP + (y - TOP) * (1 + (k["lobe"] - 1) * 0.12 * low)
    out = np.where(out > 0, out * k["out"], out)
    return cut.lods(np.c_[back, y - TOP, out], f, shade, LODS), {}
