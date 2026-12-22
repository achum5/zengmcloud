# (A part's file read back - see kit.pack - to rebuild only some of it.)
import json
import struct

import numpy as np


def read(path):
    b = open(path, "rb").read()
    assert b[:4] == b"FPK1"
    n = struct.unpack("<I", b[4:8])[0]
    meta = json.loads(b[8 : 8 + n])
    at = 8 + n
    q = meta["q"]
    items = {}
    for id, it in meta["ids"].items():
        lods = []
        for l in it["lods"]:
            nv, nt = l["nv"], l["nt"]
            pos = np.frombuffer(b, "<i2", nv * 3, at + l["pos"]).reshape(-1, 3) / q
            nor = np.frombuffer(b, "<i1", nv * 3, at + l["nor"]).reshape(-1, 3) / 127
            sh = np.frombuffer(b, "u1", nv, at + l["shade"]) / 255
            idx = np.frombuffer(b, "<u2", nt * 3, at + l["idx"]).reshape(-1, 3)
            lods.append((pos, nor, sh, idx))
        items[id] = {"bbox": it["bbox"], "lods": lods}
        if "pins" in it:
            items[id]["more"] = {"pins": it["pins"]}
        r = it.get("relief")
        if r:
            n = r["w"] * r["h"]
            h8 = np.frombuffer(b, "u1", n, at + r["at"]).reshape(r["h"], r["w"]).T
            d8 = np.frombuffer(b, "u1", n, at + r["at"] + n).reshape(r["h"], r["w"]).T
            items[id]["relief"] = {
                "x0": r["x0"],
                "y0": r["y0"],
                "res": r["res"],
                "H": r["lo"] + h8 / 255 * (r["top"] - r["lo"]),
                "D": d8 / 255,
            }
    return items
