# A TOOL, not part of the game: the people of draft night's room who are too
# far off to be there in the flesh (see draft.py, and
# src/ui/views/LiveGame/court3d/draftHall.ts): the rows of them in the
# stands - each a long strip, fronts and backs - and those at the far tables,
# each sat and clapping, from in front and from behind. Made of the people
# in the seats on the arena's floor, real 3D people rendered in Blender
# (tools/court3d-arena/fans.py SET=courtside: draft-people/courtside-0 ..
# -2.png, and where each is in them in courtsideFanSheet.ts), dressed for the
# night -
# done here once, not on a phone each time.
#
#   python3 tools/team-day/draft_people.py   (numpy, pillow)
#     -> public/img/team-day/draft-people.webp, and its places printed: the
#        same as draftHall.ts PEOPLE
import os
import random
import re

import numpy as np
from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(HERE, "..", "..")
C3D = os.path.join(ROOT, "src", "ui", "views", "LiveGame", "court3d")

src = open(os.path.join(HERE, "draft-people", "courtsideFanSheet.ts")).read()
GAP = int(re.search(r"gap: (\d+)", src).group(1))
SHADE = float(re.search(r"shadeMax: ([\d.]+)", src).group(1))
CELLS = {}
for m in re.finditer(r'cell: "(\w+)",\s*x: (\d+),\s*top: (\d+),\s*wPx: (\d+),\s*hPx: (\d+),\s*cols: (\d+)', src):
    CELLS[m.group(1)] = tuple(int(v) for v in m.groups()[1:])
MODELS = re.findall(r'\{ build: "(\w+)", outfit: "(\w+)", hair: "(\w+)", cap: (\w+) \}', open(os.path.join(C3D, "bowlFanModels.ts")).read())
L = [np.asarray(Image.open(os.path.join(HERE, "draft-people", f"courtside-{k}.png")).convert("RGB"), dtype=np.float32) for k in range(3)]


def lin(h):
    c = np.array([int(h[i : i + 2], 16) / 255 for i in (1, 3, 5)])
    return np.where(c <= 0.04045, c / 12.92, ((c + 0.055) / 1.055) ** 2.4)


def person(cell, model, colors, light=1.0):
    """(See fanPictures.ts fanPicture: the same.)"""
    x, top, w, h, cols = CELLS[cell]
    x0 = x + (model % cols) * (w + GAP)
    y0 = top + (model // cols) * (h + GAP)
    s = np.s_[y0 : y0 + h, x0 : x0 + w]
    a = L[0][s][..., 0]
    ch = np.stack([L[0][s][..., 1], L[0][s][..., 2], L[1][s][..., 0], L[1][s][..., 1], L[1][s][..., 2], L[2][s][..., 0], L[2][s][..., 1], L[2][s][..., 2]], axis=-1)
    k = SHADE / np.maximum(a, 1)
    l = np.maximum(ch.sum(-1) * k, 1e-4)
    gain = k * (l**0.75 / l) * light
    rgb = np.clip((ch @ np.stack([lin(c) for c in colors])) * gain[..., None], 0, 1)
    rgb = np.where(rgb <= 0.0031308, rgb * 12.92, 1.055 * rgb ** (1 / 2.4) - 0.055)
    return Image.fromarray(np.dstack([rgb * 255, a]).round().astype(np.uint8), "RGBA")


SKINS = ["#f1c7a5", "#e3b48f", "#d9a77f", "#b07a52", "#8a5a3b", "#5e3b26", "#74492f"]
HAIRS = ["#16120f", "#16120f", "#1f1712", "#2b1f16", "#3d2b1c", "#5a4029", "#8d8a86"]
SUITS = ["#1c2230", "#23252b", "#2e3440", "#3b3f47", "#17181d", "#4a4036", "#2a3346", "#5b5f66"]
SHIRTS = ["#f2f2ee", "#cfdcef", "#e9e4da", "#dfe7f2"]
GOWNS = ["#6d2a7c", "#1f4f8f", "#95243a", "#1d6b5a", "#b8932a", "#d8d3ca", "#1a1a1f", "#2f6f3a", "#a5506d", "#1a1a1f"]
TOPS = ["#e8e4da", "#23252b", "#1f2a44", "#5b5f66", "#7a2a34", "#2f4f4a", "#8a8d94", "#39527a", "#b9a27c", "#3a3c42", "#c9ccd1"]
PANTS = ["#1b1c20", "#1f2736", "#3a3d45", "#2a2f3a"]
man = [i for i, m in enumerate(MODELS) if m[0] in ("man", "big") and m[1] in ("tee", "zip") and m[3] == "false"]
suit = [i for i, m in enumerate(MODELS) if m[1] == "suit"]
woman = [i for i, m in enumerate(MODELS) if m[0] == "slight" and m[2] in ("long", "bun") and m[1] in ("tee", "zip")]
zips = [i for i, m in enumerate(MODELS) if m[1] == "zip" and m[0] in ("man", "big") and m[3] == "false"]


def who(rng, dressed):
    """(Skin, top, second, trousers, hair, shoes, cap, whatever else.)"""
    skin, hair = rng.choice(SKINS), rng.choice(HAIRS)
    if rng.random() < 0.42:
        g = rng.choice(GOWNS if dressed else GOWNS + TOPS)
        return rng.choice(woman), [skin, g, g, g if rng.random() < 0.5 else "#17181c", hair, "#17181c", g, "#17181c"]
    if rng.random() < (0.8 if dressed else 0.2):
        s = rng.choice(SUITS)
        return rng.choice(suit), [skin, s, rng.choice(SHIRTS), s, hair, "#111114", s, rng.choice(["#6b1f2a", "#24365c", "#1a1b20"])]
    t = rng.choice(SUITS if dressed else TOPS)
    return rng.choice(zips if dressed else man), [skin, t, rng.choice(SHIRTS), rng.choice(PANTS), hair, "#17181c", t, "#17181c"]


W = 2048
STRIP = 48
STRIPS = 5
EACH = 20  # px from one of them to the next: a seat, 20 inches
GUESTS = 40
POSES = ["sat", "clap", "satBack", "clapBack"]
CW, CH = 38, 70
out = Image.new("RGBA", (W, STRIP * STRIPS + CH * len(POSES)), (0, 0, 0, 0))
for k in range(STRIPS):
    rng = random.Random(100 + k)
    back = k >= 3
    row = Image.new("RGBA", (W, STRIP), (0, 0, 0, 0))
    n = W // EACH
    order = list(range(n))
    rng.shuffle(order)
    for i in order:
        if rng.random() < 0.05:
            continue
        m, cols = who(rng, False)
        clap = rng.random() < 0.18
        cell = ("clap" if clap else "sat") + ("Back" if back else "")
        p = person(cell, m, cols, 0.9 + rng.random() * 0.2)
        # (Down to about his knees: the rest is behind the row in front.)
        x = round(i * EACH + EACH / 2 - p.width / 2 + rng.uniform(-2, 2))
        y = STRIP - 46 + rng.randint(-1, 1)
        for wrap in (-W, 0, W):
            if x + wrap < W and x + wrap + p.width > 0:
                tmp = Image.new("RGBA", (W, STRIP), (0, 0, 0, 0))
                tmp.paste(p, (x + wrap, y))
                row = Image.alpha_composite(row, tmp)
    out.paste(row, (0, k * STRIP))
rng = random.Random(7)
for g in range(GUESTS):
    m, cols = who(rng, True)
    for j, pose in enumerate(POSES):
        p = person(pose, m, cols)
        # (Its foot at the foot of the cell, in the middle of it.)
        out.paste(p, (g * CW + (CW - p.width) // 2, STRIP * STRIPS + j * CH + CH - p.height - 1))
path = os.path.join(ROOT, "public", "img", "team-day", "draft-people.webp")
out.save(path, quality=86, method=6)
print(out.size, os.path.getsize(path), "strips", STRIPS, "x", STRIP, "guests", GUESTS, "of", CW, "x", CH)
out.convert("RGB").save("/tmp/draft-people.png")
