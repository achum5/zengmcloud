# THE FACE PARTS KIT (see README.md): what every faces.js part's 3D object
# is made with - a signed distance field sculpted by its part's module
# (nose.py, ...), meshed, the face plane cut away, three levels of detail
# made in Blender, normals from the field, a shade per point, packed for
# the game (src/ui/views/LiveGame/court3d/faceParts.ts parsePart).
#
# Units: faces.js's. A part's module sculpts each drawing where faces.js
# puts it at its first position, size 1, unflipped, unturned (the face's
# own 400 x 600 box: x right, y down, z out of the face); the kit stores
# it in the drawing's own SVG coordinates (placed - trace offset), so the
# game can place and size it with faces.js's own transform.
import json
import os
import struct

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "../../.."))


# FIELD PIECES (each a distance, under 0 inside).
def smin(a, b, k):
    h = np.clip(0.5 + 0.5 * (b - a) / k, 0.0, 1.0)
    return b * (1 - h) + a * h - k * h * (1 - h)


def smax(a, b, k):
    return -smin(-a, -b, k)


def ellipsoid(P, c, r):
    r = np.asarray(r, float)
    q = (P - np.asarray(c, float)) / r
    k0 = np.linalg.norm(q, axis=-1)
    k1 = np.linalg.norm(q / r, axis=-1)
    return k0 * (k0 - 1.0) / np.maximum(k1, 1e-6)


def pressed(P, c, r, depth):
    """A dent so deep inside an ellipsoid (add to a field): pressed in, not
    cut through - no holes for the decimator to tear."""
    q = np.sum(((P - np.asarray(c, float)) / np.asarray(r, float)) ** 2, axis=-1)
    return depth * np.clip(1 - q, 0, 1) ** 2


def trace(part):
    with open(os.path.join(HERE, "traces", f"{part}.json")) as f:
        return json.load(f)


# MESHING: the field on a grid over `box` ((x0, x1), (y0, y1), (z0, z1)),
# marching cubes; on the face, only what stands out of it kept (the face
# plane round it cut away, a flat bit inside it kept).
def mesh(field, box, step=0.5, on_face=True, cut=0.3):
    from skimage.measure import marching_cubes

    (x0, x1), (y0, y1), (z0, z1) = box
    # (Symmetric across x = its middle, so its halves mesh alike.)
    mx = (x0 + x1) / 2
    nh = int(np.ceil((x1 - x0) / 2 / step))
    xs = mx + step * np.arange(-nh, nh + 1)
    ys = np.arange(y0, y1 + step, step)
    zs = np.arange(z0, z1 + step, step)
    G = np.stack(np.meshgrid(xs, ys, zs, indexing="ij"), axis=-1)
    F = field(G)
    v, f, _, _ = marching_cubes(F, 0.0, spacing=(step, step, step))
    v += np.array([xs[0], ys[0], zs[0]])
    if on_face:
        from scipy.sparse import coo_matrix
        from scipy.sparse.csgraph import connected_components

        flat = v[f][:, :, 2].max(axis=1) <= cut
        nf = len(f)
        e = np.concatenate([f[:, [0, 1]], f[:, [1, 2]], f[:, [2, 0]]])
        e.sort(axis=1)
        fid = np.tile(np.arange(nf), 3)
        key = e[:, 0] * len(v) + e[:, 1]
        o = np.argsort(key)
        ks = key[o]
        same = np.nonzero(ks[1:] == ks[:-1])[0]
        a, b = fid[o][same], fid[o][same + 1]
        both = flat[a] & flat[b]
        A = coo_matrix((np.ones(both.sum()), (a[both], b[both])), shape=(nf, nf))
        _, lab = connected_components(A, directed=False)
        V = v[f]
        edge = (
            (V[:, :, 0].min(axis=1) < xs[0] + 1)
            | (V[:, :, 0].max(axis=1) > xs[-1] - 1)
            | (V[:, :, 1].min(axis=1) < ys[0] + 1)
            | (V[:, :, 1].max(axis=1) > ys[-1] - 1)
        )
        outer = np.unique(lab[flat & edge])
        f = f[~(flat & np.isin(lab, outer))]
    used = np.unique(f)
    remap = -np.ones(len(v), int)
    remap[used] = np.arange(len(used))
    return v[used], remap[f]


def normals(field, P, e=0.05):
    g = np.zeros_like(P)
    for a in range(3):
        d = np.zeros(3)
        d[a] = e
        g[:, a] = field(P + d) - field(P - d)
    return g / np.maximum(np.linalg.norm(g, axis=1, keepdims=True), 1e-9)


# LEVELS OF DETAIL, in Blender (Decimate, collapse), each from the last.
def decimate(v, f, target):
    import bpy  # (before bmesh: it comes with it)
    import bmesh

    me = bpy.data.meshes.new("part")
    me.from_pydata(v.tolist(), [], f.tolist())
    me.update()
    bm = bmesh.new()
    bm.from_mesh(me)
    # (Marching cubes' slivers out first, or the decimator stalls on them.)
    bmesh.ops.remove_doubles(bm, verts=bm.verts, dist=0.02)
    bmesh.ops.dissolve_degenerate(bm, edges=bm.edges, dist=0.02)
    bmesh.ops.triangulate(bm, faces=bm.faces)
    bm.to_mesh(me)
    bm.free()
    ob = bpy.data.objects.new("part", me)
    bpy.context.scene.collection.objects.link(ob)
    nf = len(me.polygons)
    if nf > target:
        m = ob.modifiers.new("dec", "DECIMATE")
        m.decimate_type = "COLLAPSE"
        m.ratio = target / nf
        m.use_collapse_triangulate = True
    ob.modifiers.new("tri", "TRIANGULATE")
    dg = bpy.context.evaluated_depsgraph_get()
    ev = ob.evaluated_get(dg)
    m2 = ev.to_mesh()
    vv = np.array([x.co[:] for x in m2.vertices], float)
    ff = np.array([p.vertices[:] for p in m2.polygons], int)
    ev.to_mesh_clear()
    bpy.data.objects.remove(ob)
    bpy.data.meshes.remove(me)
    return vv, ff


Q = 32.0  # int16 steps per unit (+-1024 units: a drawing's own coordinates run to 600)


def pack(path, head, items):
    """items: {id: {"bbox": [...], "lods": [(pos, nor, shade, idx), ...]}}
    pos in the drawing's own coordinates; nor unit; shade 0 - 1."""
    blobs = []
    off = 0

    def put(b):
        nonlocal off
        pad = (-len(b)) % 4
        blobs.append(b + b"\0" * pad)
        at = off
        off += len(b) + pad
        return at

    meta = dict(head)
    meta["q"] = Q
    meta["ids"] = {}
    for id, it in items.items():
        lods = []
        for pos, nor, shade, idx in it["lods"]:
            assert np.abs(pos).max() * Q < 32767, f"{id}: too far out to pack"
            lods.append(
                {
                    "nv": len(pos),
                    "nt": len(idx),
                    "pos": put(np.round(pos * Q).astype("<i2").tobytes()),
                    "nor": put(np.round(nor * 127).astype("<i1").tobytes()),
                    "shade": put(np.round(np.clip(shade, 0, 1) * 255).astype("u1").tobytes()),
                    "idx": put(np.asarray(idx).astype("<u2").tobytes()),
                }
            )
        meta["ids"][id] = {"bbox": it["bbox"], "lods": lods, **it.get("more", {})}
        # (And what it does to his face round it, if anything - see
        # relief.py: heights a byte each, lo - top, then how dark.)
        r = it.get("relief")
        if r is not None:
            Hh, Dd = r["H"], r["D"]
            top = max(float(Hh.max()), 1e-3)
            lo = min(float(Hh.min()), 0.0)
            h8 = np.round(np.clip((Hh - lo) / (top - lo), 0, 1) * 255).astype("u1").T
            d8 = np.round(np.clip(Dd, 0, 1) * 255).astype("u1").T
            meta["ids"][id]["relief"] = {
                "x0": round(float(r["x0"]), 3),
                "y0": round(float(r["y0"]), 3),
                "res": r["res"],
                "w": int(h8.shape[1]),
                "h": int(h8.shape[0]),
                "top": round(top, 4),
                "lo": round(lo, 4),
                "at": put(h8.tobytes() + d8.tobytes()),
            }
    hj = json.dumps(meta, separators=(",", ":")).encode()
    hj += b" " * ((-len(hj)) % 4)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fo:
        fo.write(b"FPK1")
        fo.write(struct.pack("<I", len(hj)))
        fo.write(hj)
        for b in blobs:
            fo.write(b)
    return 8 + len(hj) + off
