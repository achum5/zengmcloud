# A TOOL, not part of the game: THE FILE the things on the arena's floor are
# kept in (props.py's sets, extras.py's), written and read - see
# src/ui/views/LiveGame/court3d/gpu/props.ts, which draws it.
#
# Little-endian:
#   header: "PROP", version (2), points, opaque indices, see-through indices
#     (u32 each); feet a unit of position, the brightest light (f32 each);
#     bytes an index, the lightmap's size, flags (1: one of a pair, the other
#     its mirror across the middle of the court - drawn, not kept), how many
#     things there are many of, all the indices there are (u32 each)
#   points: x, y, z (i16 each, in units) and the way it faces, folded onto
#     a square (octahedral: two i8s); u, v (u16 each: a panel's picture);
#     its place in the lightmap (u16 each); its material, which basket's or
#     bench's it is (0 none, 1 the left, 2 the right), how much it goes
#     when that basket shakes and how much it goes down with its rim (u8
#     each, 0-255)
#   indices: the opaque triangles, then the see-through; then each thing there
#     are many of (a chair: kept once, its points off its own middle, faced
#     along y); padded to 4
#   things: of each, its first index, how many indices, how many there are of
#     it (u32 each)
#   where they are, each thing's in turn: x, y, z (i16 each, in units), the
#     way it faces (i8 each: x, y, 127 a unit), whose it is (u8: as a
#     point's), what its "any" points are made of (u8: a material), how much
#     of the light the one kept was baked in is on it (u8: 96 all, its
#     square), 0
#
# Then cut into pieces and made coarser ones of, for the game to draw what is
# in sight as fine as it shows: propsPieces.mjs, run on the file after, which
# says what it adds at the end.
import math
import os
import struct

import numpy as np

PAIR = 1
# What a thing there are many of is made of where each has its own (props.py
# MATS "any").
ANY = 23
POS = 256.0
# Faces nearer square to each other than this share the way they face where
# they meet (a rounded edge); sharper, each keeps its own.
SMOOTH = math.cos(math.radians(50))


def corner_normals(P, ids):
    """The way each corner of each triangle faces: P (n x 3 x 3), and which
    point of the thing each corner is (n x 3)."""
    fn = np.cross(P[:, 1] - P[:, 0], P[:, 2] - P[:, 0])
    ln = np.linalg.norm(fn, axis=1)
    unit = fn / np.maximum(ln, 1e-12)[:, None]
    out = np.zeros_like(P)
    order = np.argsort(ids.ravel(), kind="stable")
    flat = ids.ravel()[order]
    cuts = np.flatnonzero(np.diff(flat)) + 1
    for run in np.split(order, cuts):
        f = run // 3
        u, w = unit[f], fn[f]
        near = (u @ u.T) > SMOOTH
        out[f, run % 3] = near.astype(float) @ w
    n = np.linalg.norm(out, axis=2, keepdims=True)
    return np.where(n > 1e-12, out / np.maximum(n, 1e-12), unit[:, None, :])


def octahedral(n):
    """A way folded onto a square, two i8s in an i16 (x low, y high)."""
    n = n / np.abs(n).sum(axis=-1, keepdims=True)
    x, y, z = n[..., 0], n[..., 1], n[..., 2]
    fx = np.where(z < 0, (1 - np.abs(y)) * np.where(x >= 0, 1, -1), x)
    fy = np.where(z < 0, (1 - np.abs(x)) * np.where(y >= 0, 1, -1), y)
    a = np.clip(np.round(fx * 127), -127, 127).astype(np.int16)
    b = np.clip(np.round(fy * 127), -127, 127).astype(np.int16)
    return ((b << 8) | (a & 0xFF)).astype("<i2")


def turned(p, f):
    """Points of a thing faced along y, faced along f."""
    return np.stack([p[..., 0] * f[1] + p[..., 1] * f[0], p[..., 1] * f[1] - p[..., 0] * f[0], p[..., 2]], axis=-1)


def copy_row(c):
    """One of a thing there are many of, as the file has it: (x, y, z), the
    way it faces, whose, its material, its light."""
    (x, y, z), (fx, fy), who, mat, light = c
    return struct.pack("<hhhbbBBBB", round(x * POS), round(y * POS), round(z * POS), round(fx * 127), round(fy * 127), who, mat, min(255, round(96 * math.sqrt(light))), 0)


def write_props(path, P, ids, uv, lm, mats, clear, bmax, lm_size, flags=0, kind=None, copies=()):
    """n triangles: their corners' places (n x 3 x 3, feet), which point of
    the thing each is (n x 3), their uv and lightmap places (n x 3 x 2, v
    down the picture), their materials and weights (n x 3 x 4, u8), which
    are see-through, which of the things there are many of (-1 none) each is
    of (n each); and of each of those, where they are (see copy_row)."""
    N = corner_normals(P, ids)
    pos = np.round(P * POS)
    assert np.abs(pos).max() < 32767, "too big for its units"
    kind = np.full(len(P), -1) if kind is None else np.asarray(kind)
    # (In the order the file has them.)
    place = np.where(kind >= 0, 2 + kind, clear.astype(int))
    order = np.argsort(place, kind="stable")
    row = np.zeros(P.shape[:2] + (12,), dtype=np.int64)
    row[..., :3] = pos
    row[..., 3] = octahedral(N)
    row[..., 4:6] = np.round(np.clip(uv, 0, 1) * 65535)
    row[..., 6:8] = np.round(np.clip(lm, 0, 1) * 65535)
    row[..., 8:12] = mats
    flat = row[order].reshape(-1, 12)
    _, first, inv = np.unique(flat, axis=0, return_index=True, return_inverse=True)
    inv = inv.reshape(-1)
    # (In the order they are first drawn.)
    rank = np.empty(len(first), dtype=np.int64)
    rank[np.argsort(first)] = np.arange(len(first))
    pts = flat[np.sort(first)]
    idx = rank[inv]
    many = lambda k: 3 * int((place == k).sum())
    solid, n_clear = many(0), many(1)
    wide = len(pts) > 65535
    things, at = [], solid + n_clear
    for k, c in enumerate(copies):
        things.append((at, many(2 + k), len(c)))
        at += many(2 + k)
    with open(path, "wb") as f:
        f.write(struct.pack("<4sIIIIffIIIII", b"PROP", 2, len(pts), solid, n_clear, 1 / POS, bmax, 4 if wide else 2, lm_size, flags, len(copies), at))
        f.write(pts[:, :4].astype("<i2").tobytes())
        f.write(pts[:, 4:6].astype("<u2").tobytes())
        f.write(pts[:, 6:8].astype("<u2").tobytes())
        f.write(pts[:, 8:12].astype(np.uint8).tobytes())
        ia = idx.astype("<u4" if wide else "<u2")
        f.write(ia.tobytes())
        if ia.nbytes % 4:
            f.write(b"\0\0")
        for t in things:
            f.write(struct.pack("<III", *t))
        for c in copies:
            for one in c:
                f.write(copy_row(one))
    drawn = (solid + n_clear + sum(n * c for _, n, c in things)) // 3
    print("wrote", path, "points", len(pts), "tris", len(P), "clear", n_clear // 3, "things", [(n // 3, c) for _, n, c in things], "drawn", drawn * (2 if flags & PAIR else 1), "bytes", os.path.getsize(path))


def read_props(path):
    """A file's triangles, all that are drawn of it (each of the things there
    are many of, both of a pair): their corners (n x 3 x 3), each one's
    material."""
    with open(path, "rb") as f:
        data = f.read()
    magic, ver, nv, solid, clear, unit, _, ib, _, flags, kinds, every = struct.unpack_from("<4sIIIIffIIIII", data, 0)
    assert magic == b"PROP" and ver == 2, path
    at = 48
    pos = np.frombuffer(data, dtype="<i2", count=nv * 4, offset=at).reshape(nv, 4)[:, :3] * unit
    at += nv * 16
    mat = np.frombuffer(data, dtype=np.uint8, count=nv * 4, offset=at).reshape(nv, 4)[:, 0]
    at += nv * 4
    size = 4 if ib == 4 else 2

    def indices(first, count):
        return np.frombuffer(data, dtype="<u4" if ib == 4 else "<u2", count=count, offset=at + first * size).reshape(-1, 3).astype(np.int64)

    things = at + -(-every * size // 4) * 4
    c = things + kinds * 12
    table = [struct.unpack_from("<III", data, things + 12 * k) for k in range(kinds)]
    clear_at = solid
    tail = c + 12 * sum(t[2] for t in table)
    if data[tail : tail + 4] == b"PCES":
        # (Cut into pieces: each at its finest alone, those first.)
        pieces, levels, clear_at = struct.unpack_from("<III", data, tail + 4)
        solid = sum(struct.unpack_from(f"<{pieces}I", data, tail + 16 + levels * 4 + pieces * 24))
    idx = np.concatenate([indices(0, solid), indices(clear_at, clear)])
    P, M = [pos[idx]], [mat[idx[:, 0]]]
    if flags & PAIR:
        P.append((P[0] * [-1, 1, 1] + [94.0, 0, 0])[:, ::-1])
        M.append(M[0])
    for first, n, many in table:
        ix = indices(first, n)
        for _ in range(many):
            x, y, z, fx, fy, _, m, _, _ = struct.unpack_from("<hhhbbBBBB", data, c)
            c += 12
            P.append(turned(pos[ix], (fx / 127, fy / 127)) + np.array([x, y, z]) * unit)
            own = mat[ix[:, 0]].copy()
            own[own == ANY] = m
            M.append(own)
    return np.concatenate(P), np.concatenate(M)
