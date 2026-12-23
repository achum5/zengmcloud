# A TOOL, not part of the game: the crowd's pictures (fans.py's, in
# public/img/arena/fans-0.png .. fans-2.png), from those as they are:
#
# - a phone's copy of them, fans-small-0.png .. -2.png: PX pixels to a foot
#   (as big as a phone ever has a fan - see bowlGl.ts bakeLayout), laid out
#   again. A third of the pixels to fetch, make ready and hold while each fan
#   is put together.
# - how much of each picture there is anybody in (FAN_EDGES): two trapezoids
#   round everybody in that way, one on the other. A fan is drawn as those,
#   not as his whole picture: half of it is nobody, and every pixel of it
#   costs the card as much as one of him.
#
#   python3 tools/court3d-arena/fansSmall.py   (after fans.py; numpy, PIL)
import os
import random
import re
import zlib

import numpy as np
from PIL import Image

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../..")
PICS = os.path.join(ROOT, "public/img/arena")
GAME = os.path.join(ROOT, "src/ui/views/LiveGame/court3d")
PX = 7
GAP = 2
# (How much of a pixel is him, of 255, before it counts as somebody.)
SOMEBODY = 40

src = open(os.path.join(GAME, "bowlFanModels.ts")).read()
sheet = src[src.index("export const FAN_SHEET") :]
num = lambda k: float(re.search(rf"\b{k}: ([\d.]+)", sheet)[1])
BIG_PX, BIG_GAP = num("px"), int(num("gap"))
MODELS = len(re.findall(r"\bbuild:", src[src.index("FAN_MODELS") : src.index("export const FAN_SHEET")].split("= [", 1)[1]))
cells = []
for m in re.finditer(r'\{\s*cell: "(\w+)",(.*?)\}', sheet, re.S):
    c = {k: float(v) for k, v in re.findall(r"(\w+): (-?[\d.]+)", m[2])}
    c["cell"] = m[1]
    cells.append(c)
big = [
    Image.open(os.path.join(PICS, f"fans-{k}.png")).convert("RGB") for k in range(3)
]


def picture(k, c, i):
    w, h, cols = int(c["wPx"]), int(c["hPx"]), int(c["cols"])
    x = int(c["x"]) + (i % cols) * (w + BIG_GAP)
    y = int(c["top"]) + (i // cols) * (h + BIG_GAP)
    return big[k].crop((x, y, x + w, y + h))


# SMALL: each picture from his foot and his left edge as they are, room added
# at its top and its right to come out in whole pixels.
by = BIG_PX / PX
for c in cells:
    c["sw"] = int(np.ceil(c["wPx"] / by - 1e-6))
    c["sh"] = int(np.ceil(c["hPx"] / by - 1e-6))


def small(k, c, i):
    p = picture(k, c, i)
    w, h = c["sw"] * by, c["sh"] * by
    room = Image.new("RGB", (int(np.ceil(w)), int(np.ceil(h))))
    room.paste(p, (0, room.height - p.height))
    return room.resize(
        (c["sw"], c["sh"]), Image.BOX, box=(0, room.height - h, w, room.height)
    )


# (Laid out: each way a block of everybody in it, the blocks on shelves.)
rng = random.Random(7)
best = None
for _ in range(30000):
    W = rng.choice([1024, 1152, 1280, 1408])
    cols = [rng.choice([3, 5, 6, 8, 10, 15, 30]) for _ in cells]
    size = [
        (n * (c["sw"] + GAP), -(-MODELS // n) * (c["sh"] + GAP))
        for n, c in zip(cols, cells)
    ]
    if max(w for w, _ in size) > W + GAP:
        continue
    order = sorted(range(len(cells)), key=lambda i: -size[i][1])
    x = y = shelf = 0
    at = {}
    for i in order:
        w, h = size[i]
        if x + w > W + GAP:
            x, y, shelf = 0, y + shelf, 0
        at[i] = (x, y)
        x += w
        shelf = max(shelf, h)
    H = y + shelf - GAP
    if best is None or W * H < best[0]:
        best = (W * H, W, H, cols, at)
_, W, H, cols, at = best
print(f"small: {W} x {H}")
out = [Image.new("RGB", (W, H)) for _ in range(3)]
for i, c in enumerate(cells):
    c["scols"], (c["sx"], c["stop"]) = cols[i], at[i]
    for j in range(MODELS):
        for k in range(3):
            out[k].paste(
                small(k, c, j),
                (
                    c["sx"] + (j % cols[i]) * (c["sw"] + GAP),
                    c["stop"] + (j // cols[i]) * (c["sh"] + GAP),
                ),
            )
crc = 0
for k, p in enumerate(out):
    crc = zlib.crc32(p.tobytes(), crc)
    p.save(os.path.join(PICS, f"fans-small-{k}.png"), optimize=True)


# HOW MUCH OF EACH HE IS IN: from the middle of him out each way, a row at a
# time; then the two trapezoids with the least in them that hold it all.
def least(ext, b, k):
    """Where the line through k at b has to be at row 0 to clear ext[:b]."""
    y = np.arange(b)
    need = 0.0
    for s in (y, y + 1):
        t = 1 - s / b
        ok = t > 1e-9
        need = max(need, (k + (ext[:b][ok] - k) / t[ok]).max())
    return max(need, 0.0)


def side(ext, b):
    hi = max(ext[b - 1], ext[b])
    best = None
    for k in np.arange(hi, ext.max() * 1.4 + 1, 1.0):
        t = least(ext, b, k)
        f = least(ext[::-1], len(ext) - b, k)
        a = (t + k) / 2 * b + (k + f) / 2 * (len(ext) - b)
        if best is None or a < best[0]:
            best = (a, t, k, f)
    return best


edges = {}
for c in cells:
    w, h = int(c["wPx"]), int(c["hPx"])
    him = np.zeros((h, w), bool)
    for i in range(MODELS):
        him |= np.asarray(picture(0, c, i))[:, :, 0] > SOMEBODY
    # (A pixel all round him to spare: he fades out over it.)
    him = np.pad(him, 1)
    him = him[2:] | him[1:-1] | him[:-2]
    him = (him | np.roll(him, 1, 1) | np.roll(him, -1, 1))[:, 1:-1]
    mid = int(np.argmax(him.sum(0)))
    x = np.arange(w)
    left = np.array([mid - x[r].min() if r.any() else 0 for r in him])
    right = np.array([x[r].max() + 1 - mid if r.any() else 0 for r in him])
    left, right = np.maximum(left, 0), np.maximum(right, 0)
    top = int(np.argmax(him.any(1)))
    foot = h - int(np.argmax(him.any(1)[::-1]))
    left, right = left[top:foot], right[top:foot]
    n = len(left)
    a, b, l, r = min(
        (side(left, b)[0] + side(right, b)[0], b, side(left, b), side(right, b))
        for b in range(4, n - 4)
    )
    ft = lambda px: px / BIG_PX
    fx = lambda px: c["left"] + ft(np.clip(mid + px, 0, w))
    fy = lambda row: ft(h - top - row) - c["under"]
    # (Up from his seat: his foot, the middle, his top - each its left, right.)
    edges[c["cell"]] = [
        [fy(n), fx(-l[3]), fx(r[3])],
        [fy(b), fx(-l[2]), fx(r[2])],
        [fy(0), fx(-l[1]), fx(r[1])],
    ]
    print(f"{c['cell']}: {a / (w * h):.2f} of its picture")

r4 = lambda v: f"{v:.4f}".rstrip("0").rstrip(".")
lines = [
    "// MADE BY A TOOL, NOT BY HAND: tools/court3d-arena/fansSmall.py, from the",
    "// crowd's pictures (see bowlFanModels.ts).",
    "",
    "// A phone's copy of them (public/img/arena/fans-small-0.png .. -2.png): the",
    "// same people, the same ways, the same way round - fewer pixels to a foot.",
    "export const FAN_SHEET_SMALL = {",
    f"size: [{W}, {H}],",
    f'version: "{crc:08x}",',
    f"gap: {GAP},",
    f"px: {PX},",
    "cells: [",
]
for c in cells:
    lines.append(
        f'{{ cell: "{c["cell"]}", x: {c["sx"]}, top: {c["stop"]}, wPx: {c["sw"]}, '
        f'hPx: {c["sh"]}, cols: {c["scols"]}, left: {r4(c["left"])}, '
        f'w: {r4(c["sw"] / PX)}, h: {r4(c["sh"] / PX)}, under: {r4(c["under"])} }},'
    )
lines += [
    "],",
    "} as const;",
    "",
    "// How much of each picture there is anybody in: across him at his foot, at his",
    "// widest and at his top - how far up from his seat (feet), and from where to",
    "// where (from his middle).",
    "export const FAN_EDGES = {",
]
for name, e in edges.items():
    lines.append(f"{name}: [{', '.join('[' + ', '.join(map(r4, p)) + ']' for p in e)}],")
lines += ["} as const;", ""]
open(os.path.join(GAME, "bowlFanSmall.ts"), "w").write("\n".join(lines))
