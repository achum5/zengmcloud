# A TOOL, not part of the game: a room's light made one across the seams of
# its lightmap (see roomkit.py export_room, which runs it on every bake).
#
# A ROUND THING IS CUT to be laid flat on the lightmap: a cushion, a seat's
# shoulder, a pipe - in pieces, each of them baked, and its grain smoothed
# out, on its own. Where two of them meet the light is a little off from one
# to the other, and what is one smooth surface shows as facets. So along each
# such seam - an edge of two triangles that face the same way there, laid in
# two places on the lightmap - both sides are brought to what is between
# them, and what that took is let go across each piece, less and less.
import numpy as np

# (How alike two ways are on one surface; how far in from a seam it is let
# go, in texels; how many times over it is done, each on what is left.)
ONE = 0.985
# (Two faces that turn more than this from one to the other - 40 degrees -
# have an edge between them, rounded or not: the lip of a window.)
TURN = 0.766
REACH = 40
ROUNDS = 4
# (As wide as a side need be to be believed as much as any, in texels.)
WIDE = 12
LEAST = 0.6


def _pieces(tris_uv):
    """Which piece of the lightmap each triangle is on (joined where they
    share a place on it)."""
    at = np.unique(np.round(tris_uv.reshape(-1, 2) * 64).astype(np.int64), axis=0, return_inverse=True)[1].reshape(-1, 3)
    lab = np.arange(at.max() + 1)
    while True:
        least = lab[at].min(axis=1)
        new = lab.copy()
        for k in range(3):
            np.minimum.at(new, at[:, k], least)
        new = new[new]
        if (new == lab).all():
            return np.unique(lab[at[:, 0]], return_inverse=True)[1].reshape(-1)
        lab = new


def _laid(uv, piece, size):
    """The piece each texel is of (-1, none), its margin two texels wide."""
    of = np.full((size, size), -1, dtype=np.int64)
    for t, k in zip(uv, piece):
        x0, y0 = np.maximum(np.floor(t.min(axis=0)).astype(int), 0)
        x1, y1 = np.minimum(np.ceil(t.max(axis=0)).astype(int), size - 1)
        (ax, ay), (bx, by), (cx, cy) = t
        d = (by - cy) * (ax - cx) + (cx - bx) * (ay - cy)
        if x1 < x0 or y1 < y0 or abs(d) < 1e-12:
            continue
        ys, xs = np.mgrid[y0 : y1 + 1, x0 : x1 + 1]
        a = ((by - cy) * (xs - cx) + (cx - bx) * (ys - cy)) / d
        b = ((cy - ay) * (xs - cx) + (ax - cx) * (ys - cy)) / d
        inside = (a >= -1e-4) & (b >= -1e-4) & (a + b <= 1 + 1e-4)
        of[ys[inside], xs[inside]] = k
    for _ in range(2):
        for ax, by in ((0, 1), (0, -1), (1, 1), (1, -1)):
            sh = np.roll(of, by, axis=ax)
            of = np.where((of < 0) & (sh >= 0), sh, of)
    return of


def _seams(P, ways, uv):
    """The edges laid in two places that are one surface: (n, 2 sides, 2
    ends, x y), and whose sides they are."""
    n = len(P)
    at = np.unique(np.round(P.reshape(-1, 3) * 2048).astype(np.int64), axis=0, return_inverse=True)[1].reshape(n, 3)
    a = np.concatenate([at[:, k] for k in range(3)])
    b = np.concatenate([at[:, (k + 1) % 3] for k in range(3)])
    ea = np.stack([np.concatenate([uv[:, k] for k in range(3)]), np.concatenate([uv[:, (k + 1) % 3] for k in range(3)])], 1)
    wa = np.stack([np.concatenate([ways[:, k] for k in range(3)]), np.concatenate([ways[:, (k + 1) % 3] for k in range(3)])], 1)
    turn = a > b
    ea[turn] = ea[turn][:, ::-1]
    wa[turn] = wa[turn][:, ::-1]
    flat = np.cross(P[:, 1] - P[:, 0], P[:, 2] - P[:, 0])
    flat /= np.maximum(np.linalg.norm(flat, axis=1), 1e-12)[:, None]
    key = np.minimum(a, b) * (at.max() + 1) + np.maximum(a, b)
    order = np.argsort(key, kind="stable")
    key = key[order]
    out, whose = [], []
    for step in (1, 2, 3):
        i = np.flatnonzero(key[step:] == key[:-step])
        x, y = order[i], order[i + step]
        same = ((wa[x] * wa[y]).sum(axis=2) > ONE).all(axis=1) & (np.abs(ea[x] - ea[y]).max(axis=(1, 2)) > 0.02) & (a[x] != b[x]) & ((flat[x % n] * flat[y % n]).sum(axis=1) > TURN)
        out.append(np.stack([ea[x[same]], ea[y[same]]], 1))
        whose.append(np.stack([x[same] % n, y[same] % n], 1))
    return np.concatenate(out), np.concatenate(whose)


def one(P, ways, uv, layers):
    """The layers (h, w, 3: as bright as they look, not as the light is)
    with their seams gone. P, ways: each triangle's corners, and how it
    faces there; uv: where they are on it, in texels."""
    size = layers[0].shape[0]
    seams = _seams(P, ways, uv)
    if not len(seams[0]):
        return layers
    piece = _pieces(uv)
    of = _laid(uv, piece, size)
    # (How many texels wide a side is there is how much is made of what it
    # has. A strip less than one - an edge cut off a box - has no texel of
    # its own: what shows on it is that of the face it is laid down with, and
    # that is not to be drawn over to the face round the corner.)
    seams, sides = seams
    a, b = uv[:, 1] - uv[:, 0], uv[:, 2] - uv[:, 0]
    area = np.abs(a[:, 0] * b[:, 1] - a[:, 1] * b[:, 0])
    wide = area[sides] / np.maximum(np.linalg.norm(seams[:, :, 1] - seams[:, :, 0], axis=2), 1e-6)
    has = wide.min(axis=1) > LEAST
    seams, sides, wide = seams[has], sides[has], wide[has]
    if not len(seams):
        return layers
    sure = np.minimum(wide, WIDE) ** 2 + 1e-4
    sure /= sure.sum(axis=1, keepdims=True)
    # (Along each, a place every half texel.)
    spots, trust, own = [], [], []
    for s, w, k in zip(seams, sure, piece[sides]):
        n = int(np.ceil(np.linalg.norm(s[:, 1] - s[:, 0], axis=1).max() * 2)) + 1
        t = np.linspace(0, 1, n)[:, None, None]
        spots.append(s[None, :, 0] * (1 - t) + s[None, :, 1] * t)
        trust.append(np.repeat(w[None], n, axis=0))
        own.append(np.repeat(k[None], n, axis=0))
    trust = np.concatenate(trust)[..., None].astype(np.float32)
    q = np.clip(np.concatenate(spots), 0, size - 1.001)
    lo = np.floor(q).astype(int)
    f = q - lo
    tx, wt = [], []
    for dx, dy in ((0, 0), (1, 0), (0, 1), (1, 1)):
        tx.append((lo[..., 1] + dy) * size + lo[..., 0] + dx)
        wt.append((f[..., 0] if dx else 1 - f[..., 0]) * (f[..., 1] if dy else 1 - f[..., 1]))
    tx, wt = np.stack(tx, -1), np.stack(wt, -1)
    # (What is changed is its own piece's: where they lie side by side on the
    # lightmap some of what is seen of one is the next one's.)
    may = wt * (of.reshape(-1)[tx] == np.concatenate(own)[..., None])
    # (Each texel's neighbors on its own piece.)
    on = np.flatnonzero(of.reshape(-1) >= 0)
    num = np.full(size * size, -1, dtype=np.int64)
    num[on] = np.arange(len(on))
    flat = of.reshape(-1)
    near = []
    for d in (1, -1, size, -size):
        o = np.clip(on + d, 0, size * size - 1)
        near.append(np.where(flat[o] == flat[on], num[o], -1))
    out = []
    for L in layers:
        v = L.reshape(-1, 3).astype(np.float32).copy()
        seen = lambda: (v[tx] * wt[..., None]).sum(axis=2)
        was = np.abs(np.diff(seen(), axis=1)).mean()
        for _ in range(ROUNDS):
            s = seen()
            off = (s * trust).sum(axis=1, keepdims=True) - s
            give = np.zeros_like(v)
            much = np.zeros(len(v), dtype=np.float32)
            for k in range(4):
                np.add.at(give, tx[..., k].reshape(-1), (off * may[..., k, None]).reshape(-1, 3))
                np.add.at(much, tx[..., k].reshape(-1), may[..., k].reshape(-1))
            held = much[on] > 0.2
            c = np.where(held[:, None], give[on] / np.maximum(much[on], 1e-6)[:, None], 0).astype(np.float32)
            fixed = c[held]
            for _ in range(REACH):
                total = np.zeros_like(c)
                count = np.full(len(c), 0.06, dtype=np.float32)
                for o in near:
                    has = o >= 0
                    total[has] += c[o[has]]
                    count[has] += 1
                c = total / count[:, None]
                c[held] = fixed
            v[on] += c
        print("seams", len(seams), "off by", round(float(was), 4), "->", round(float(np.abs(np.diff(seen(), axis=1)).mean()), 4))
        out.append(np.maximum(v, 0).reshape(L.shape))
    return out


# A room's files as they are (its light once more into its picture, a little
# of it lost): for one baked before this.
#
#   python tools/team-day/onelight.py public/img/team-day/hotel.bin ...
if __name__ == "__main__":
    import sys

    from PIL import Image

    import roomfile

    for path in sys.argv[1:]:
        P, tris, lm, unit = roomfile.shape_of(roomfile.opened(path))
        light = path[: -len(".bin")] + "-light.webp"
        pic = np.asarray(Image.open(light).convert("RGB"), dtype=np.float32) / 255
        size = pic.shape[0]
        halves = [pic[:, k : k + size] for k in range(0, pic.shape[1], size)]
        print(path)
        halves = one((P * unit)[tris], roomfile.corner_ways(P, tris), (lm * size - 0.5)[tris], halves)
        out = np.clip(np.round(np.concatenate(halves, axis=1) * 255), 0, 255).astype(np.uint8)
        Image.fromarray(out, "RGB").save(light, quality=92, method=6)
