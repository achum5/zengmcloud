# python3 tools/heads/parts/build.py <part> [id,id]
# Builds every 3D object of one faces.js part (its module: <part>.py) into
# public/img/heads/parts/<part>.bin - then bump its `v` in faceParts.ts
# PART_FILES. Needs: pip install bpy scipy scikit-image (Blender 5.3).
import importlib
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kit  # noqa: E402

part = sys.argv[1]
M = importlib.import_module(part)
# (Its drawings traced, if it is bent to them - his ears are not.)
tr = kit.trace(M.PART) if getattr(M, "TRACED", True) else {}
only = sys.argv[2].split(",") if len(sys.argv) > 2 else None
out = os.path.join(kit.REPO, "public/img/heads/parts", f"{M.PART}.bin")
items = {}
# (Some only: the rest kept as built.)
if only and os.path.exists(out):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import unpack  # noqa: E402

    items = unpack.read(out)
for id in only or M.IDS:
    # (Cut from the sculpted man - see cut.py - or sculpted as a field.)
    if hasattr(M, "build"):
        lods, more = M.build(id, tr.get(id))
        items[id] = {"bbox": tr[id]["bbox"] if id in tr else [0, 0, 0, 0], "lods": lods, "more": more}
        print(id, [len(l[3]) for l in lods], flush=True)
        continue
    field, shade, box = M.sculpt(id, tr[id])
    v, f = kit.mesh(field, box, on_face=M.HEAD.get("rest", "face") == "face")
    off = np.array([*tr[id]["offset"], 0.0])
    lods = []
    vv, ff = v, f
    for target in M.LODS:
        vv, ff = kit.decimate(vv, ff, target)
        lods.append((vv - off, kit.normals(field, vv), shade(vv), ff))
    items[id] = {"bbox": tr[id]["bbox"], "lods": lods}
    # (Its shade on his face round it, if it casts one.)
    if hasattr(M, "face_shade"):
        x0, y0, res, Hh, Dd = M.face_shade(id, field, box)
        items[id]["relief"] = {"x0": x0 - off[0], "y0": y0 - off[1], "res": res, "H": Hh, "D": Dd}
    print(id, len(f), "->", [len(l[3]) for l in lods], flush=True)
n = kit.pack(out, {"part": M.PART, **M.HEAD}, {k: items[k] for k in M.IDS if k in items})
print("wrote", out, n, "bytes")
