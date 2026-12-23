# A TOOL, not part of the game: a set of things on the arena's floor made
# into THE GAME'S - its light baked by Cycles into a picture of the light
# alone (no colors of its own: a team's paint is put on in the game), its
# points and where each of them is in that written beside it (propfile.py).
# props.py's sets and extras.py's.
import math
import os
import struct
import time
import zlib

import bmesh
import bpy
import numpy as np
from mathutils import kdtree
from propfile import corner_normals, turned, write_props


def png(path, rgb):
    """An RGB picture as a PNG, each row filtered whichever way leaves the
    least to store (as an optimizer would: the light is smooth, and
    unfiltered it took half as much again)."""
    h, w, _ = rgb.shape
    a = rgb.astype(np.int32).reshape(h, w * 3)
    left = np.zeros_like(a)
    left[:, 3:] = a[:, :-3]
    up = np.zeros_like(a)
    up[1:] = a[:-1]
    ul = np.zeros_like(a)
    ul[1:, 3:] = a[:-1, :-3]
    g = left + up - ul
    pa, pb, pc = np.abs(g - left), np.abs(g - up), np.abs(g - ul)
    paeth = np.where((pa <= pb) & (pa <= pc), left, np.where(pb <= pc, up, ul))
    ways = [((a - b) % 256).astype(np.uint8) for b in (0, left, up, (left + up) // 2, paeth)]
    cost = np.stack([np.abs(f.astype(np.int8).astype(np.int32)).sum(axis=1) for f in ways])
    best = cost.argmin(axis=0)
    raw = b"".join(bytes([int(best[y])]) + ways[best[y]][y].tobytes() for y in range(h))

    def chunk(t, d):
        c = struct.pack(">I", len(d)) + t + d
        return c + struct.pack(">I", zlib.crc32(t + d) & 0xFFFFFFFF)

    with open(path, "wb") as f:
        f.write(b"\x89PNG\r\n\x1a\n")
        f.write(chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)))
        f.write(chunk(b"IDAT", zlib.compress(raw, 9)))
        f.write(chunk(b"IEND", b""))


def as_drawn(me):
    """The way each corner faces, as the game draws it (propfile.py), given
    to the mesh: the light is baked for the shape that is seen - a rounded
    edge shades round, not in the steps of its flat faces."""
    me.calc_loop_triangles()
    tris = me.loop_triangles
    co = np.zeros(len(me.vertices) * 3)
    me.vertices.foreach_get("co", co)
    ids = np.zeros(len(tris) * 3, dtype=np.int32)
    tris.foreach_get("vertices", ids)
    loops = np.zeros(len(tris) * 3, dtype=np.int32)
    tris.foreach_get("loops", loops)
    n = np.zeros((len(me.loops), 3))
    n[loops] = corner_normals(co.reshape(-1, 3)[ids].reshape(-1, 3, 3), ids.reshape(-1, 3)).reshape(-1, 3)
    me.polygons.foreach_set("use_smooth", np.ones(len(me.polygons), dtype=bool))
    me.normals_split_custom_set([tuple(v) for v in n])
    return n


def guides(me, N, LM):
    """Where each texel of the lightmap is on the props, which way it faces
    there, and whether it is on them at all (as plane.py's) - and, of what
    is too thin to have a texel's middle on it, points all along it: which
    texel each is in, where it is, which way it faces."""
    missed = []
    # (Along a triangle: its corners, and between them.)
    along = [(i / 12, j / 12, (12 - i - j) / 12) for i in range(13) for j in range(13 - i)]
    pos = np.zeros((LM, LM, 3), dtype=np.float32)
    nrm = np.zeros((LM, LM, 3), dtype=np.float32)
    cov = np.zeros((LM, LM), dtype=bool)
    me.calc_loop_triangles()
    lml = me.uv_layers["lm"].data
    for tri in me.loop_triangles:
        P = np.array([me.vertices[me.loops[li].vertex_index].co for li in tri.loops], dtype=np.float64)
        T = np.array([(lml[li].uv[0] * LM - 0.5, (1 - lml[li].uv[1]) * LM - 0.5) for li in tri.loops])
        x0, y0 = np.floor(T.min(axis=0)).astype(int)
        x1, y1 = np.ceil(T.max(axis=0)).astype(int)
        x0, y0 = max(x0, 0), max(y0, 0)
        x1, y1 = min(x1, LM - 1), min(y1, LM - 1)
        thin = lambda: missed.extend((np.clip(np.round(np.array(w) @ T).astype(int), 0, LM - 1), np.array(w) @ P, np.array(w) @ N[list(tri.loops)]) for w in along)
        if x1 < x0 or y1 < y0:
            thin()
            continue
        xs, ys = np.meshgrid(np.arange(x0, x1 + 1), np.arange(y0, y1 + 1))
        (ax, ay), (bx, by), (cx, cy) = T
        d = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy)
        if abs(d) < 1e-12:
            continue
        l0 = ((by - cy) * (xs - cx) + (cx - bx) * (ys - cy)) / d
        l1 = ((cy - ay) * (xs - cx) + (ax - cx) * (ys - cy)) / d
        l2 = 1 - l0 - l1
        inside = (l0 >= -1e-4) & (l1 >= -1e-4) & (l2 >= -1e-4)
        if not inside.any():
            thin()
            continue
        w = np.stack([l0[inside], l1[inside], l2[inside]], axis=1)
        yy, xx = ys[inside], xs[inside]
        pos[yy, xx] = w @ P
        nrm[yy, xx] = w @ N[list(tri.loops)]
        cov[yy, xx] = True
    return pos, nrm, cov, missed


def denoise(me, layer, N, LM, R=4):
    """The bake's grain smoothed out: each texel the mean of those round it
    on the lightmap near it on the props and facing the same way."""
    pos, nrm, cov, missed = guides(me, N, LM)
    area3 = sum(p.area for p in me.polygons)
    texel = math.sqrt(area3 / max(1, cov.sum()))
    sp, ss = 2.5 * texel, R / 2.0
    pad = lambda a: np.pad(a, [(R, R), (R, R)] + [(0, 0)] * (a.ndim - 2))
    P, Nn, C, L = pad(pos), pad(nrm), pad(cov.astype(np.float32)), pad(layer)
    acc = np.zeros_like(layer)
    wsum = np.zeros((LM, LM), dtype=np.float32)
    for dy in range(-R, R + 1):
        for dx in range(-R, R + 1):
            if dx * dx + dy * dy > R * R:
                continue
            sl = (slice(R + dy, R + dy + LM), slice(R + dx, R + dx + LM))
            d2 = ((P[sl] - pos) ** 2).sum(axis=2)
            nn = np.clip((Nn[sl] * nrm).sum(axis=2), 0, 1) ** 16
            w = np.exp(-(dx * dx + dy * dy) / (2 * ss * ss)) * np.exp(-d2 / (2 * sp * sp)) * nn * C[sl]
            wsum += w
            acc += w[..., None] * L[sl]
    o = np.where(cov[..., None], acc / np.maximum(wsum, 1e-6)[..., None], 0)
    have = cov.copy()
    # (What had no texel of its own: lit as what is nearest it on the props
    # facing about its way.)
    if missed:
        near = kdtree.KDTree(int(cov.sum()))
        yy, xx = np.nonzero(cov)
        for i, q in enumerate(pos[yy, xx]):
            near.insert(q, i)
        near.balance()
        for (x, y), q, n in missed:
            if not have[y, x]:
                found = near.find_n(q, 24)
                best = max(found, key=lambda f: float(nrm[yy[f[1]], xx[f[1]]] @ n) - f[2] / (4 * texel))[1]
                o[y, x] = o[yy[best], xx[best]]
                have[y, x] = True
    for _ in range(6):
        s = np.zeros_like(o)
        n = np.zeros((LM, LM), dtype=np.float32)
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1), (-1, -1), (-1, 1), (1, -1), (1, 1)):
            s += np.roll(np.roll(o * have[..., None], dy, axis=0), dx, axis=1)
            n += np.roll(np.roll(have, dy, axis=0), dx, axis=1)
        grow = (~have) & (n > 0)
        o[grow] = s[grow] / n[grow][..., None]
        have |= grow
    print("texel", round(texel, 4), "ft; covered", int(cov.sum()))
    return o.astype(np.float32)


def corners(me):
    """Its triangles' corners (n x 3 x 3, the game's frame), wound as the
    card has them (the game's frame is the mirror of Blender's: the other
    way round, each still faces out), and which face each is of."""
    me.calc_loop_triangles()
    tris = me.loop_triangles
    co = np.zeros(len(me.vertices) * 3)
    me.vertices.foreach_get("co", co)
    ids = np.zeros(len(tris) * 3, dtype=np.int32)
    tris.foreach_get("vertices", ids)
    face = np.zeros(len(tris), dtype=np.int32)
    tris.foreach_get("polygon_index", face)
    P = co.reshape(-1, 3)[ids].reshape(-1, 3, 3)[:, ::-1] * [1, -1, 1]
    return P, ids.reshape(-1, 3)[:, ::-1], face


def spread(me, kind, copies, but):
    """Everywhere else the things there are many of are (`but`: for each,
    which are kept, there already), as one object to shade it and be lit
    round it."""
    P, _, face = corners(me)
    mids = np.array([p.material_index for p in me.polygons])[face]
    kinds = kind[face]
    out, mats, whose = [], [], []
    for k, many in enumerate(copies):
        here, own = P[kinds == k], mids[kinds == k]
        x0, y0, z0 = many[0][0]
        base = here - np.array([x0, y0, z0])
        f0 = many[0][1]
        base = turned(base, (-f0[0], f0[1]))
        for i, c in enumerate(many):
            if i in but.get(k, ()):
                continue
            out.append(turned(base, c[1]) + np.array(c[0]))
            mats.append(own)
            whose.append(np.full(len(own), len(whose)))
    Q = (np.concatenate(out)[:, ::-1] * [1, -1, 1]).reshape(-1, 3)
    m = bpy.data.meshes.new("spread")
    m.from_pydata([tuple(p) for p in Q], [], [(i, i + 1, i + 2) for i in range(0, len(Q), 3)])
    for mt in me.materials:
        m.materials.append(mt)
    m.polygons.foreach_set("material_index", np.concatenate(mats).astype(np.int32))
    ob = bpy.data.objects.new("spread", m)
    bpy.context.scene.collection.objects.link(ob)
    return ob, np.concatenate(whose)


def drop_unseen(bm, copies):
    """The undersides of what stands on something - on the floor, or a thing
    there are many of on its own foot - taken out: nobody sees them."""
    kind = bm.faces.layers.int["kind"]
    out = []
    for f in bm.faces:
        foot = copies[f[kind] - 1][0][0][2] if f[kind] > 0 else 0.0
        if f.normal.z < -0.99 and all(v.co.z < foot + 0.003 for v in f.verts):
            out.append(f)
    bmesh.ops.delete(bm, geom=out, context="FACES")


def kinds_of(me):
    """Which of the things there are many of each face is of (-1 none)."""
    a = np.zeros(len(me.polygons), dtype=np.int32)
    if "kind" in me.attributes:
        me.attributes["kind"].data.foreach_get("value", a)
    return a - 1


def made(copies, again):
    """Which of each of the things there are many of are kept: the first, and
    those another of its kind stands in place of (`again`: see props.py
    many_of - itself nowhere else)."""
    kept = {k: {0} for k in range(len(copies))}
    for of, at in again.values():
        kept[of - 1].add(at)
    return kept


def the_rest(me, copies, again):
    """All of them but the ones kept, stood where they are."""
    if copies:
        spread(me, kinds_of(me), copies, made(copies, again))


def bake(ob, samples, target):
    scene = bpy.context.scene
    scene.cycles.samples = samples
    scene.render.bake.margin = 3
    scene.render.bake.target = target
    for o in scene.objects:
        o.select_set(o is ob)
    bpy.context.view_layer.objects.active = ob
    t0 = time.time()
    with bpy.context.temp_override(selected_objects=[ob], selected_editable_objects=[ob], active_object=ob, object=ob):
        bpy.ops.object.bake(type="DIFFUSE", pass_filter={"DIRECT", "INDIRECT"}, target=target, margin=3)
    print("baked", ob.name, round(time.time() - t0, 1), "s", flush=True)


def levels(props, kind, copies, again):
    """How much light each of the things there are many of has on it, beside
    the first of its kind (the one kept)."""
    ob, whose = spread(props.data, kind, copies, {k - 1: {0} for k in again})
    m = ob.data
    m.color_attributes.new("lit", "FLOAT_COLOR", "CORNER")
    m.color_attributes.active_color_index = 0
    # (The one kept out of the way: it is one of these.)
    props.hide_render = True
    bake(ob, 32, "VERTEX_COLORS")
    props.hide_render = False
    lit = np.zeros(len(m.loops) * 4, dtype=np.float32)
    m.color_attributes["lit"].data.foreach_get("color", lit)
    lit = lit.reshape(-1, 3, 4)[..., :3].mean(axis=(1, 2))
    area = np.zeros(len(m.polygons), dtype=np.float32)
    m.polygons.foreach_get("area", area)
    each = np.bincount(whose, lit * area) / np.bincount(whose, area)
    bpy.data.objects.remove(ob)
    out, at = [], 0
    for k, many in enumerate(copies):
        if k + 1 in again:
            out.append([])
            continue
        e = each[at : at + len(many)] / each[at]
        at += len(many)
        print("light on each", len(many), "of them", e.min().round(2), "-", e.max().round(2))
        out.append(e)
    return out


def export_props(props, path, LM, SAMPLES, weights, see, flags=0, copies=(), again={}):
    """The mesh's light baked, and its file and its light's picture written.
    `weights(part, x)`: a point's last three bytes; `see`: which of its
    materials are see-through; `copies`: of each of the things there are
    many of (the mesh has the first of each, its faces' "kind" the thing's
    number, from 1), where each is: ((x, y, z), the way it faces, whose, its
    material); `again`: those that are another of them in fewer faces (see
    props.py many_of) - in the file as things none of which stands anywhere,
    after the one they are."""
    me = props.data
    kind = kinds_of(me)
    light_on = levels(props, kind, copies, again) if copies else []
    the_rest(me, copies, again)
    lm = me.uv_layers.new(name="lm")
    me.uv_layers.active = lm
    for o in bpy.context.scene.objects:
        o.select_set(o is props)
    bpy.context.view_layer.objects.active = props
    bpy.ops.object.mode_set(mode="EDIT")
    bpy.ops.mesh.select_all(action="SELECT")
    t0 = time.time()
    bpy.ops.uv.smart_project(angle_limit=math.radians(66), island_margin=0.0, area_weight=0.0, correct_aspect=True, scale_to_bounds=False)
    bpy.ops.uv.pack_islands(rotate=True, margin_method="FRACTION", margin=3.0 / LM, shape_method="CONCAVE")
    bpy.ops.object.mode_set(mode="OBJECT")
    print("unwrapped", round(time.time() - t0, 1), "s", flush=True)
    N = as_drawn(me)

    img = bpy.data.images.new("light", LM, LM, alpha=False, float_buffer=True)
    for m in me.materials:
        n = m.node_tree.nodes.new("ShaderNodeTexImage")
        n.image = img
        m.node_tree.nodes.active = n
    bake(props, SAMPLES, "IMAGE_TEXTURES")
    a = np.zeros(LM * LM * 4, dtype=np.float32)
    img.pixels.foreach_get(a)
    light = denoise(me, a.reshape(LM, LM, 4)[::-1, :, :3], N, LM)
    bmax = float(np.percentile(light.max(axis=2), 99.7) * 1.15) or 1.0
    enc = np.clip(np.round(255 * np.sqrt(np.clip(light / bmax, 0, 1))), 0, 255).astype(np.uint8)
    light_path = path[: -len(".bin")] + "-light.png"
    png(light_path, enc)

    P, ids, face = corners(me)
    loops = np.zeros(len(face) * 3, dtype=np.int32)
    me.loop_triangles.foreach_get("loops", loops)
    loops = loops.reshape(-1, 3)[:, ::-1]

    def corner_uv(name):
        a = np.zeros(len(me.loops) * 2)
        me.uv_layers[name].data.foreach_get("uv", a)
        return a.reshape(-1, 2)[loops] * [1, -1] + [0, 1]

    def of_face(name):
        a = np.zeros(len(me.polygons), dtype=np.int32)
        if name in me.attributes:
            me.attributes[name].data.foreach_get("value", a)
        return a[face]

    mids = np.array([p.material_index for p in me.polygons])[face]
    mats = np.array([[(m, *weights(int(pt), c[0])) for c in tri] for m, pt, tri in zip(mids, of_face("part"), P)], dtype=np.uint8)
    # (Each of the things there are many of about its own middle, faced
    # along y.)
    kinds = kind[face]
    for k, many in enumerate(copies):
        (at, f) = many[0][:2]
        P[kinds == k] = turned(P[kinds == k] - np.array(at), (-f[0], f[1]))
    # (Pieces laid on each other never meet: points told apart as made.)
    write_props(path, P, ids, corner_uv("uv"), corner_uv("lm"), mats, np.isin(mids, list(see)), bmax, LM, flags, kinds, [[(*c, e) for c, e in zip(many, light_on[k])] for k, many in enumerate(copies)])
    print("light", light_path, os.path.getsize(light_path), "bmax", round(bmax, 4), flush=True)
