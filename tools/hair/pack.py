# Pack a groom's cards (JSON from groom.py) and its rendered strand tiles into the
# game's files: <cut>.bin (cards) and <cut>.png (the atlas, its mips stacked under it,
# each mip's alpha scaled to keep as much of it covered at the alpha test as level 0).
# usage: python pack.py cards.json tiles.png outdir [atlas]
# (tiles.png "-": only the cards - a cut laid with a picture already packed.)
import sys, json, struct
import numpy as np
from PIL import Image

cards = json.load(open(sys.argv[1]))
out = sys.argv[3]
cut = cards['cut']
# (Its picture under its own name, or one shared by several cuts.)
atlas = sys.argv[4] if len(sys.argv) > 4 else cut

# --- cards: "HCD1", lods, tiles; per lod: cards, rows, across; vertices int16 x6
# (Long hair hanging far down him: how far off his skull at half the
# steps, "HCD3", where 64ths of a unit would not reach.)
far = max(abs(vv[3]) for l in cards['lods'] for c in l['cards'] for vv in c) * 64 > 32767
HH = 32 if far else 64
b = bytearray(b'HCD3' if far else b'HCD2')
b += struct.pack('<HH', len(cards['lods']), cards['tiles'])
for l in cards['lods']:
    b += struct.pack('<HBB', len(l['cards']), l['rows'], l['across'])
    v = np.array([vv for c in l['cards'] for vv in c], np.float64)
    q = np.empty((len(v), 7), np.int16)
    q[:, 0:3] = np.round(np.clip(v[:, 0:3], -1, 1) * 32767)
    q[:, 3] = np.round(np.clip(v[:, 3] * HH, -32767, 32767))
    q[:, 4] = np.round(np.clip(v[:, 4] / cards['tiles'], 0, 1) * 32767)
    q[:, 5] = np.round(np.clip(v[:, 5], 0, 1) * 32767)
    q[:, 6] = np.round(np.clip(v[:, 6], 0, 1.95) * 16384)
    b += q.tobytes()
open(f'{out}/{cut}.bin', 'wb').write(bytes(b))
if sys.argv[2] == '-':
    print('cards only', len(b))
    sys.exit()
tiles = np.array(Image.open(sys.argv[2])).astype(np.float32)
tiles /= 65535.0 if tiles.max() > 255 else 255.0

# --- atlas: color pushed out into the empty texels (no dark fringes), then mips.
rgb = tiles[..., :3].copy(); a = tiles[..., 3].copy()
def pushpull(rgb, a):
    """Fill rgb where a is ~0 from coarser averages (push-pull)."""
    w = (a > 0.02).astype(np.float32)
    levels = [(rgb * w[..., None], w)]
    while min(levels[-1][1].shape) > 1:
        c, ww = levels[-1]
        h, wd = ww.shape[0] // 2 * 2, ww.shape[1] // 2 * 2
        c = c[:h, :wd].reshape(h // 2, 2, wd // 2, 2, 3).sum((1, 3))
        ww = ww[:h, :wd].reshape(h // 2, 2, wd // 2, 2).sum((1, 3))
        levels.append((c, ww))
    fill = levels[-1][0] / np.maximum(levels[-1][1], 1e-6)[..., None]
    for c, ww in reversed(levels[:-1]):
        up = np.repeat(np.repeat(fill, 2, 0), 2, 1)
        up = np.pad(up, ((0, ww.shape[0] - up.shape[0]), (0, ww.shape[1] - up.shape[1]), (0, 0)), mode='edge')
        own = c / np.maximum(ww, 1e-6)[..., None]
        k = np.clip(ww, 0, 1)[..., None]
        fill = own * k + up * (1 - k)
    return fill
rgb = pushpull(rgb, a)
TEST = 0.5
cov0 = (a > TEST).mean()
mips = []
cr, ca = rgb, a
while True:
    mips.append((cr, ca))
    # (The game takes so many: hairCards.ts LEVELS, after the biggest.)
    if ca.shape[1] <= 16 or len(mips) >= 7: break
    h, w = ca.shape
    cr = cr.reshape(h // 2, 2, w // 2, 2, 3).mean((1, 3))
    raw = ca.reshape(h // 2, 2, w // 2, 2).mean((1, 3))
    # scale this level's alpha so as much of it passes the test as at level 0
    lo, hi = 0.5, 4.0
    for _ in range(20):
        m = (lo + hi) / 2
        if (np.clip(raw * m, 0, 1) > TEST).mean() < cov0: lo = m
        else: hi = m
    ca = np.clip(raw * (lo + hi) / 2, 0, 1)
# (The biggest is never seen: a card that big on the screen would be a head
# thousands of pixels tall. Shipped from the next size down.)
mips = mips[1:]
import os
for f in os.listdir(out):
    if f.startswith(atlas + '.') and f.endswith('.png'):
        os.remove(f'{out}/{f}')
total = 0
for k, (cr, ca) in enumerate(mips):
    im = np.concatenate([cr, ca[..., None]], -1)
    fn = f'{out}/{atlas}.{k}.png'
    Image.fromarray(np.round(np.clip(im, 0, 1) * 255).astype(np.uint8), 'RGBA').save(fn, optimize=True)
    total += os.path.getsize(fn)
print('levels', len(mips), 'bytes', total, 'cov0', round(float(cov0), 3))
