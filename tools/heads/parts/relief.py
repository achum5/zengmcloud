# python3 tools/heads/parts/relief.py <part> [<part>...]
# THE FACE'S LINES AS HIS SKIN'S OWN RELIEF (eyeLine, smileLine, miscLine -
# see crease.py): no mesh of their own and nothing drawn - each the height
# of his skin over his face's own shape at each point round it, and how
# shaded down in it (the light kept out of a fold), in the drawing's own
# coordinates, every RES units; put into his face where faces.js puts the
# drawing (see headGeo.ts lineRelief), lit as his face is lit. Writes
# public/img/heads/parts/<part>.bin (FPK1, no levels of detail, a `relief`
# per id: x0, y0 its first point, res, w x h, `top` its highest - the
# heights a byte each, lo - top, then how dark, a byte each, 0 - 1, each
# row across a column of x... see faceParts.ts parsePart) - then bump its
# `v` in faceParts.ts PART_FILES.
import importlib
import json
import os
import struct
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kit  # noqa: E402

RES = 1.0


def build(part):
    M = importlib.import_module(part)
    tr = kit.trace(M.PART)
    meta = {"part": M.PART, **M.HEAD, "q": kit.Q, "ids": {}}
    blobs = []
    off = 0
    for id in M.IDS:
        c = M.crease(id, tr[id])
        x0, y0, H, D = c.grids(RES)
        ox, oy = tr[id]["offset"]
        top = max(float(H.max()), 1e-3)
        lo = min(float(H.min()), 0.0)
        # (Rows down the drawing, each across it.)
        h8 = np.round(np.clip((H - lo) / (top - lo), 0, 1) * 255).astype("u1").T
        d8 = np.round(D * 255).astype("u1").T
        b = h8.tobytes() + d8.tobytes()
        b += b"\0" * ((-len(b)) % 4)
        meta["ids"][id] = {
            "bbox": tr[id]["bbox"],
            "lods": [],
            "relief": {
                "x0": round(x0 - ox, 3),
                "y0": round(y0 - oy, 3),
                "res": RES,
                "w": int(h8.shape[1]),
                "h": int(h8.shape[0]),
                "top": round(top, 4),
                "lo": round(lo, 4),
                "at": off,
            },
        }
        blobs.append(b)
        off += len(b)
        print(id, h8.shape, "top", round(top, 2), "lo", round(lo, 2), "dark", round(float(D.max()), 2), flush=True)
    hj = json.dumps(meta, separators=(",", ":")).encode()
    hj += b" " * ((-len(hj)) % 4)
    out = os.path.join(kit.REPO, "public/img/heads/parts", f"{M.PART}.bin")
    with open(out, "wb") as fo:
        fo.write(b"FPK1")
        fo.write(struct.pack("<I", len(hj)))
        fo.write(hj)
        for b in blobs:
            fo.write(b)
    print("wrote", out, os.path.getsize(out), "bytes")


for p in sys.argv[1:]:
    build(p)
