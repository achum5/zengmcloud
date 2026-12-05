# merge lit (R from luminance, A) and tangent (G, B) renders
import sys; import numpy as np; from PIL import Image
lit = np.array(Image.open(sys.argv[1])).astype(np.float32); tan = np.array(Image.open(sys.argv[2])).astype(np.float32)
k = 65535.0 if lit.max() > 255 else 255.0
lit /= k; tan /= (65535.0 if tan.max() > 255 else 255.0)
out = np.zeros_like(lit)
lum = lit[..., :3].mean(-1)
a = lit[..., 3]
# Only its own light and shade among the strands (the coils), not how lit
# the card is root to tip: the luminance over its coverage-weighted average
# round it (a wide blur), so every part of a card is as bright on average.
def blur(x, r):
    k = np.exp(-0.5 * (np.arange(-3 * r, 3 * r + 1) / r) ** 2); k /= k.sum()
    x = np.apply_along_axis(lambda v: np.convolve(v, k, 'same'), 0, x)
    return np.apply_along_axis(lambda v: np.convolve(v, k, 'same'), 1, x)
R = max(4, lit.shape[0] // 24)
avg = blur(lum * a, R) / np.maximum(blur(a, R), 1e-3)
out[..., 0] = np.clip(0.5 * lum / np.maximum(avg, 1e-3), 0, 1)
out[..., 1:3] = tan[..., 1:3]
out[..., 3] = lit[..., 3]
# (Tiles of a rope seen side on - a loc: `merge.py lit tan out N a,b,..`, of
# N tiles side by side, those - shaded round across, as a rope is lit from
# in front: its sides turning away into shade. The blur above took that
# out with the light across the card.)
if len(sys.argv) > 5:
    n = int(sys.argv[4]); tw = out.shape[1] // n
    u = (np.arange(tw) + 0.5) / tw
    shade = 0.5 + 0.5 * np.sqrt(np.clip(np.sin(np.pi * np.clip((u - 0.06) / 0.88, 0, 1)), 0, 1))
    for t in map(int, sys.argv[5].split(',')):
        out[:, t * tw:(t + 1) * tw, 0] *= shade[None, :]
Image.fromarray(np.round(out * 65535).astype(np.uint16) if False else np.round(out * 255).astype(np.uint8), 'RGBA').save(sys.argv[3])
print('lit mean', out[...,0][out[...,3] > 0.5].mean(), 'p10/p90', np.percentile(out[...,0][out[...,3]>0.5],[10,90]))
