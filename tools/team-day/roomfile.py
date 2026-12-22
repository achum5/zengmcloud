# A TOOL, not part of the game: a room's file (see roomkit.py export_room,
# which writes it, and src/ui/views/LiveGame/court3d/teamDay/room.ts, which
# reads it) made ready for what its surfaces shine with and what they are
# made of: every point given the way its surface faces there, and which
# piece of the room it is of - a plank, a cushion, a door - and which way
# that piece is long.
#
#   python tools/team-day/roomfile.py public/img/team-day/*.bin
#     (every room's file as it was exported before this; one that is ready
#     is left as it is. A room exported now is written ready.)
#
# THAT GOES WHERE A PICTURE'S PLACE IS KEPT (uv), which nothing but what has
# a picture on it - a nameplate, a logo, a screen - uses: no byte more a
# point. For the rest: u, 10 bits of the way it faces and 6 of its piece's
# number; v, 10 bits more of the way it faces, 2 for which way its piece is
# long (x, y, z), 4 more of its number. (The way: an octahedron unfolded.)
# Which of the materials are pictures is at the file's end: a byte each.
#
# IN LOTS: its triangles are sorted into lots of what is near each other (at
# most LOT of them), what is around each at the very end, so the game draws
# only those in the picture - and each is of one group, so those of a group
# left out aren't drawn at all. What is big - a wall, a floor - is in the last:
# drawn after what is in front of it, most of it never worked out.
#
# ROUND EDGES: two faces that meet at less than SMOOTH are one surface
# there, and a point's way is the ways of the faces round it, the bigger
# the more it counts - so a box with its edges cut (box(bevel=...)) by one
# narrow face shades as a flat one with a round edge.
import gzip
import math
import struct
import sys

import numpy as np

# WHOLE: where a long edge runs along several short ones - a wall over a row
# of windows - each has its own points, and a line of dots of what is behind
# shows between them as they are drawn. The long one is given the short
# ones' points.
#
#   python tools/team-day/roomfile.py --again public/img/team-day/*.bin
#     (a ready room's file taken apart and made ready anew: after a change
#     here.)
SMOOTH = math.cos(math.radians(50))
VERSION = 3
LOT = 1800
BIG = 7.0  # feet
ON = 0.004  # feet: as near an edge as this is on it


def opened(path):
    with open(path, "rb") as f:
        b = f.read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def kept(path, b):
    with gzip.GzipFile(path, "wb", compresslevel=9, mtime=0) as f:
        f.write(b)


def corner_ways(P, tris):
    """Each triangle's corners' ways: (n, 3, 3)."""
    # (Points in one place are one: a room's file has a point for each piece
    # of the lightmap it is on.)
    at = np.unique(P, axis=0, return_inverse=True)[1].reshape(-1)
    T = P[tris].astype(np.float64)
    c = np.cross(T[:, 1] - T[:, 0], T[:, 2] - T[:, 0])
    area = np.linalg.norm(c, axis=1)
    N = c / np.maximum(area, 1e-12)[:, None]
    corner = at[tris].reshape(-1)
    face = np.repeat(np.arange(len(tris)), 3)
    order = np.argsort(corner, kind="stable")
    corner, face = corner[order], face[order]
    starts = np.flatnonzero(np.r_[True, corner[1:] != corner[:-1]])
    ends = np.r_[starts[1:], len(corner)]
    out = np.zeros((len(tris) * 3, 3))
    for a, b in zip(starts, ends):
        f = face[a:b]
        n = N[f]
        near = (n @ n.T) > SMOOTH
        out[order[a:b]] = near @ (n * area[f][:, None])
    flat = np.repeat(N, 3, axis=0)
    ln = np.linalg.norm(out, axis=1)
    out = np.where((ln > 1e-9)[:, None], out / np.maximum(ln, 1e-9)[:, None], flat)
    return out.reshape(-1, 3, 3)


def pieces(P, tris, mat):
    """Which piece each triangle is of (what is joined to it, of the same
    material), and which way each piece is long."""
    at = np.unique(P, axis=0, return_inverse=True)[1].reshape(-1)
    # (Joined up, by the least number each point has been seen with.)
    pts = at[tris].astype(np.int64) * 256 + mat[:, None]
    uniq, t = np.unique(pts, return_inverse=True)
    t = t.reshape(-1, 3)
    lab = np.arange(len(uniq))
    while True:
        least = lab[t].min(axis=1)
        new = lab.copy()
        for k in range(3):
            np.minimum.at(new, t[:, k], least)
        new = new[new]
        if (new == lab).all():
            break
        lab = new
    _, piece = np.unique(lab[t[:, 0]], return_inverse=True)
    n = piece.max() + 1
    lo = np.full((n, 3), np.inf)
    hi = np.full((n, 3), -np.inf)
    for k in range(3):
        np.minimum.at(lo, piece, P[tris[:, k]])
        np.maximum.at(hi, piece, P[tris[:, k]])
    return piece, (hi - lo).argmax(axis=1), n


def unfolded(n):
    """The way n on an octahedron laid flat: two numbers, 0 to 1."""
    p = n[:, :2] / np.abs(n).sum(axis=1)[:, None]
    under = (1 - np.abs(p[:, ::-1])) * np.where(p >= 0, 1, -1)
    p = np.where((n[:, 2] < 0)[:, None], under, p)
    return p * 0.5 + 0.5


def lots(P, tris, big, group):
    """The triangles' order, lot after lot, and how many are in each: each
    lot of one group (`group`: each triangle's), so what is left out of the
    room - see RoomLook.hide - is left undrawn."""
    T = P[tris]
    lo, hi = T.min(axis=1), T.max(axis=1)
    mid = (lo + hi) / 2
    large = (hi - lo).max(axis=1) > big
    order, sizes = [], []

    def cut(of):
        if len(of) == 0:
            return
        if len(of) <= LOT:
            order.append(of)
            sizes.append(len(of))
            return
        m = mid[of]
        by = np.argsort(m[:, (m.max(axis=0) - m.min(axis=0)).argmax()], kind="stable")
        half = len(of) // 2
        for part in (by[:half], by[half:]):
            cut(of[np.sort(part)])

    def of_each(which):
        for g in np.unique(group):
            cut(np.flatnonzero(which & (group == g)))

    of_each(~large)
    small = len(order)
    of_each(large)
    print(f"lots {small} + {len(order) - small} big")
    return np.concatenate(order), sizes


def whole(P, tris, on):
    """The triangles with every edge that has other edges' points on it cut
    at them: the triangles (n, 3), numbers from len(P) on being new points,
    and the new points: where each is, between which two, how far along."""
    at = np.unique(P, axis=0, return_inverse=True)[1].reshape(-1)
    n = len(tris)
    a = np.concatenate([tris[:, k] for k in range(3)])
    b = np.concatenate([tris[:, (k + 1) % 3] for k in range(3)])
    key = np.minimum(at[a], at[b]).astype(np.int64) * len(P) + np.maximum(at[a], at[b])
    _, inv, count = np.unique(key, return_inverse=True, return_counts=True)
    # (Only what is open: an edge that two triangles have is whole.)
    open_ = np.flatnonzero(count[inv.reshape(-1)] == 1)
    ends = np.unique(np.concatenate([at[a[open_]], at[b[open_]]]))
    first = np.empty(at.max() + 1, dtype=np.int64)
    first[at] = np.arange(len(P))
    Q = P[first[ends]].astype(np.float64)
    order = np.argsort(Q[:, 0], kind="stable")
    ends, Q = ends[order], Q[order]
    cuts = {}
    for e in open_.tolist():
        A, B = P[a[e]].astype(np.float64), P[b[e]].astype(np.float64)
        i, j = np.searchsorted(Q[:, 0], [min(A[0], B[0]) - on, max(A[0], B[0]) + on])
        q, d = Q[i:j], B - A
        t = (q - A) @ d / (d @ d)
        off = ((q - A - t[:, None] * d) ** 2).sum(axis=1)
        edge = on / math.sqrt(d @ d)
        here = np.flatnonzero((off < on * on) & (t > edge) & (t < 1 - edge))
        if len(here):
            here = here[np.argsort(t[here])]
            cuts.setdefault(e % n, {})[e // n] = [(first[ends[i + h]], t[h]) for h in here]
    out, of, new = [], [], []
    for k, sides in cuts.items():
        # (Round it: its corners and the points between them.)
        corner = tris[k].tolist()
        rows = []
        for side in range(3):
            row = [corner[side]]
            for v, t in sides.get(side, ()):
                row.append(len(P) + len(new))
                new.append((v, corner[side], corner[(side + 1) % 3], t))
            rows.append(row + [corner[(side + 1) % 3]])
        # (Cut in two at the middle of what is on a side, till none is.)
        todo = [rows]
        while todo:
            r = todo.pop()
            side = max(range(3), key=lambda i: len(r[i]))
            if len(r[side]) == 2:
                out.append([r[0][0], r[1][0], r[2][0]])
                of.append(k)
                continue
            x, y, z = r[side], r[(side + 1) % 3], r[(side + 2) % 3]
            m = len(x) // 2
            todo.append([x[: m + 1], [x[m], z[0]], z])
            todo.append([x[m:], y, [z[0], x[m]]])
    keep = np.ones(n, dtype=bool)
    keep[list(cuts)] = False
    if out:
        # (Each where the one it is of was: the file is smaller for it.)
        order = np.argsort(np.concatenate([np.flatnonzero(keep), of]), kind="stable")
        tris = np.concatenate([tris[keep], np.array(out, dtype=np.int64)])[order]
    return tris, new


def apart(b):
    """A ready file as it was before it was made ready."""
    P, idx, _, _ = shape_of(b)
    nv, ni, ns = struct.unpack_from("<3I", b, 8)
    n_anchors, n_mats, n_slots = struct.unpack_from("<3I", b, 40)
    at = 60 + n_anchors * 4
    for _ in range(n_mats):
        at = b.index(0, at) + 1
    at = -(-at // 4) * 4
    head = bytearray(b[:at])
    cols = columns(b, nv, at)
    at = -(-(at + nv * 16 + ni * 3) // 4) * 4
    after = b[at : at + ns * 12 + n_slots * 12]
    pictured = np.frombuffer(b, "u1", n_mats, at + len(after)).astype(bool)
    rows = np.stack(cols, 1).astype("<u2")
    mat = rows[:, 3] & 255
    rows[~pictured[mat], 4:6] = (0, 65535)
    struct.pack_into("<I", head, 4, VERSION - 1)
    struct.pack_into("<I", head, 32, 4)
    out = bytes(head) + rows[:, :4].tobytes() + rows[:, 4:6].tobytes() + rows[:, 6:].tobytes()
    return out + idx.astype("<u4").tobytes() + after


def ready(b):
    """A room's file made ready (or as it is, if it is)."""
    magic, version, nv, ni, ns = struct.unpack_from("<4sIIII", b, 0)
    assert magic == b"ROOM"
    if version >= VERSION:
        return b
    head = bytearray(b[:60])
    index_bytes, _, n_anchors, n_mats, n_slots = struct.unpack_from("<5I", b, 32)
    at = 60 + n_anchors * 4
    names = 0
    while names < n_mats:
        if b[at] == 0:
            names += 1
        at += 1
    at = -(-at // 4) * 4
    before = bytes(b[60:at])
    pos = np.frombuffer(b, "u1", nv * 8, at).reshape(nv, 8)
    at += nv * 8
    uv = np.frombuffer(b, "<u2", nv * 2, at).reshape(nv, 2)
    at += nv * 4
    lm = np.frombuffer(b, "<u2", nv * 2, at).reshape(nv, 2)
    at += nv * 4
    idx = np.frombuffer(b, "<u4" if index_bytes == 4 else "<u2", ni, at).astype(np.int64).reshape(-1, 3)
    at += -(-(ni * index_bytes) // 4) * 4
    after = bytes(b[at:])

    P = pos[:, :6].copy().view("<i2").reshape(nv, 3).astype(np.int64)
    # (Nothing of it: a sliver laid flat by how fine a place is kept.)
    T = P[idx]
    real = np.abs(np.cross(T[:, 1] - T[:, 0], T[:, 2] - T[:, 0])).max(axis=1) > 0
    idx = idx[real]
    unit = struct.unpack_from("<f", b, 20)[0]
    was = len(idx)
    idx, new = whole(P, idx, ON / unit)
    if new:
        v, i, j, t = (np.array(x) for x in zip(*new))
        more = pos[i].copy()
        more[:, :6] = pos[v, :6]
        pos = np.concatenate([pos, more])
        P = np.concatenate([P, P[v]])
        between = lambda c: np.concatenate([c, np.round(c[i] + (c[j].astype(np.float64) - c[i]) * t[:, None]).astype("<u2")])
        uv, lm = between(uv), between(lm)
    print(f"edges made whole: {len(new)} points, triangles {was} -> {len(idx)}")
    order, sizes = lots(P, idx, BIG / unit, pos[idx[:, 0], 7])
    idx = idx[order]
    mat = pos[idx[:, 0], 6].astype(np.int64)
    # (A point with no picture had none of one: 0 down the picture is its
    # top, 65535 kept.)
    has = ~((uv == [0, 65535]).all(axis=1) | (uv == 0).all(axis=1))
    pictured = np.zeros(n_mats, dtype=np.uint8)
    pictured[np.unique(pos[has, 6])] = 1

    ways = corner_ways(P, idx)
    piece, long_way, n_pieces = pieces(P, idx, mat)
    corner = idx.reshape(-1)
    o = unfolded(ways.reshape(-1, 3))
    q = np.round(o * 1023).astype(np.uint32)
    # (A number of its own, as far from its neighbors' as they go.)
    num = ((piece.astype(np.uint64) * 2654435761) >> np.uint64(7)) & np.uint64(1023)
    num = np.repeat(num.astype(np.uint32), 3)
    lw = np.repeat(long_way[piece].astype(np.uint32), 3)
    u = (q[:, 0] << 6) | (num & 63)
    v = (q[:, 1] << 6) | (lw << 4) | (num >> 6)
    pic = pictured[pos[corner, 6]].astype(bool)
    u = np.where(pic, uv[corner, 0], u).astype("<u2")
    v = np.where(pic, uv[corner, 1], v).astype("<u2")
    rows = np.zeros((len(corner), 16), dtype="u1")
    rows[:, :8] = pos[corner]
    rows[:, 8:12] = np.stack([u, v], 1).astype("<u2").view("u1").reshape(-1, 4)
    rows[:, 12:] = lm[corner].astype("<u2").copy().view("u1").reshape(-1, 4)
    # (In the order they are first drawn.)
    _, first, inv = np.unique(rows.view("V16").reshape(-1), return_index=True, return_inverse=True)
    rank = np.argsort(np.argsort(first))
    new = rank[inv.reshape(-1)]
    pts = rows[np.sort(first)]
    n = len(pts)
    wide = n > 65535
    struct.pack_into("<I", head, 4, VERSION)
    struct.pack_into("<II", head, 8, n, len(new))
    struct.pack_into("<I", head, 32, 4 if wide else 2)
    out = bytes(head) + before
    # KEPT SMALL: each of a point's eight numbers down all the points, as
    # how far it is on from the point's before - its low bytes, then its
    # high ones; each corner's point as how far back it is from the furthest
    # yet, in three bytes the same way. (Gzip makes far less of that than of
    # points whole: a room comes down the line quicker than one with nothing
    # of its surfaces in it did.)
    cols = pts.copy().view("<u2").reshape(n, 8).astype(np.int32)
    for k in range(8):
        d = np.diff(cols[:, k], prepend=0).astype("<i2")
        z = ((d << 1) ^ (d >> 15)).astype("<u2")
        out += (z & 255).astype("u1").tobytes() + (z >> 8).astype("u1").tobytes()
    most = np.maximum.accumulate(new)
    most = np.r_[-1, most[:-1]]
    back = (most + 1 - new).astype(np.uint32)
    for k in range(3):
        out += ((back >> (8 * k)) & 255).astype("u1").tobytes()
    out += b"\0" * (-len(out) % 4)
    out += after + pictured.tobytes() + b"\0" * (-n_mats % 4)
    out += struct.pack("<I", len(sizes))
    first = 0
    for size in sizes:
        at = P[idx[first : first + size]].reshape(-1, 3)
        out += struct.pack("<II6h", first * 3, size * 3, *at.min(axis=0), *at.max(axis=0))
        first += size
    print(f"points {nv} -> {n}, triangles {ni // 3} -> {len(new) // 3}, pieces {n_pieces}, pictures {int(pictured.sum())}")
    return out


def columns(b, nv, at):
    """A ready file's points: their eight numbers, one after another."""
    cols = []
    for _ in range(8):
        low, high = (np.frombuffer(b, "u1", nv, at + nv * k).astype(np.int32) for k in (0, 1))
        z = low | (high << 8)
        cols.append(np.cumsum((z >> 1) ^ -(z & 1)) & 65535)
        at += nv * 2
    return cols


def shape_of(b):
    """A ready file's points (whole units), its triangles, where each point
    is on its light (0 to 1, down), feet a unit."""
    magic, version, nv, ni, _ = struct.unpack_from("<4sIIII", b, 0)
    assert magic == b"ROOM" and version == VERSION
    n_anchors, n_mats = struct.unpack_from("<2I", b, 40)
    at = 60 + n_anchors * 4
    for _ in range(n_mats):
        at = b.index(0, at) + 1
    at = -(-at // 4) * 4
    cols = columns(b, nv, at)
    at += nv * 16
    low, mid, high = (np.frombuffer(b, "u1", ni, at + ni * k).astype(np.int64) for k in range(3))
    back = low | (mid << 8) | (high << 16)
    idx = np.empty(ni, dtype=np.int64)
    most = 0
    for i, d in enumerate(back.tolist()):
        idx[i] = most - d
        most = max(most, idx[i] + 1)
    P = np.stack(cols[:3], 1).astype("<u2").view("<i2").astype(np.int64)
    return P, idx.reshape(-1, 3), np.stack(cols[6:], 1) / 65535, struct.unpack_from("<f", b, 20)[0]


if __name__ == "__main__":
    again = "--again" in sys.argv
    for path in [a for a in sys.argv[1:] if a != "--again"]:
        b = opened(path)
        if again:
            b = apart(b)
        r = ready(b)
        if r is b:
            print(path, "is ready")
            continue
        print(path)
        kept(path, r)
