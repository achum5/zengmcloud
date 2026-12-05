# Render tiles of combed hair locks for hair cards with Cycles (straight to
# wavy hair a few inches long: side parts, middle parts, combed back, shags,
# fringes - and long hair): a strip of hair lying along a card root to tip
# (+y), its strands gathered in a few locks, each lock a little raised in
# the middle, tips thinning out over the last of it. Rooted all along the
# card (hair comes in from cards above), so a card of any length shows hair
# all down it. Output as short_tiles.py (after merge.py): R = lit shade,
# G/B = strand way, A = coverage.
# usage: MODE=lit|tan python lock_tiles.py out.png [tilesJSON]
import sys, json, math, os
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 1024         # tile pixels
W, L = 12.0, 48.0          # tile size, mm (across, root->tip)
# n strands; locks across; gather (how far a lock's hairs come together at
# its tip, 0..1); wave (mm) and its length (mm); spread (radians); tip (how
# much of the tile is its thinning tips); fly (stray hairs a tile).
TILES = [
    dict(seed=31, n=1900, locks=(5, 7), gather=0.45, wave=0.15, wl=(18, 30), spread=0.035, tip=0.2, fly=3),
    dict(seed=32, n=1900, locks=(4, 6), gather=0.55, wave=0.2, wl=(16, 26), spread=0.04, tip=0.2, fly=3),
    dict(seed=33, n=2000, locks=(6, 8), gather=0.4, wave=0.12, wl=(20, 34), spread=0.03, tip=0.18, fly=2),
    dict(seed=34, n=1900, locks=(5, 7), gather=0.5, wave=0.18, wl=(18, 28), spread=0.04, tip=0.2, fly=3),
    dict(seed=41, n=1800, locks=(3, 5), gather=0.7, wave=0.45, wl=(26, 40), spread=0.05, tip=0.24, fly=8),
    dict(seed=42, n=1800, locks=(3, 4), gather=0.75, wave=0.55, wl=(24, 36), spread=0.05, tip=0.26, fly=8),
    dict(seed=43, n=1850, locks=(3, 5), gather=0.7, wave=0.4, wl=(28, 44), spread=0.05, tip=0.22, fly=6),
    dict(seed=44, n=1800, locks=(3, 4), gather=0.8, wave=0.5, wl=(24, 38), spread=0.06, tip=0.28, fly=10),
]
if len(sys.argv) > 2:
    TILES = json.loads(sys.argv[2])

def smooth_noise(rng, n, k=4):
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def lock_tile(rng, x00, cfg):
    out = []
    nseg = 64
    # The locks: where each lies across the tile, how wide, how it waves.
    k = int(rng.integers(cfg["locks"][0], cfg["locks"][1] + 1))
    cx = 0.06 * W + (np.arange(k) + 0.5 + rng.uniform(-0.25, 0.25, k)) * W * 0.88 / k
    wide = W / k * rng.uniform(0.75, 1.05, k)
    wl = rng.uniform(*cfg["wl"], k)
    ph = rng.uniform(0, 2 * math.pi, k)
    amp = cfg["wave"] * rng.uniform(0.6, 1.3, k)
    drift = rng.normal(0, 0.03, k)
    for _ in range(cfg["n"]):
        j = int(rng.integers(0, k))
        # (Rooted anywhere down the tile, or before it: hair from above.)
        y0 = rng.uniform(-0.45 * L, 0.55 * L)
        ln = rng.uniform(0.55, 1.0) * L
        # (Ends: most go on past the tile; those whose tip is on it end in
        # its last part - the cut's ragged ends.)
        # (Every hair ends by the last of the tile, the most of them in it:
        # its locks' tips thinning out to points.)
        y1 = min(y0 + ln, L * (1 - cfg["tip"] * rng.uniform(0, 1) ** 0.6))
        if y1 <= y0 + 2:
            continue
        y = np.linspace(y0, y1, nseg)
        t = (y - y0) / max(1e-6, y1 - y0)
        # across: its place in its lock, coming in toward the lock's middle
        # down it (gathered), the lock's wave, its own small wander
        off = rng.normal(0, 0.34) * wide[j]
        # (Gathered down it, and to a point at its tip: each lock ends in
        # a point, not cut square.)
        g = (1 - cfg["gather"] * np.clip(y / L, 0, 1) ** 1.3) * (1 - 0.8 * np.clip((y - (y1 - 0.35 * L * cfg["tip"] / 0.2 * 0.5)) / (0.35 * L), 0, 1))
        a = rng.normal(0, cfg["spread"])
        # (Fewer toward the tile's sides: its edges soft and ragged, no
        # straight line down a card.)
        xr = abs(cx[j] + off - W / 2) / (W / 2)
        if rng.uniform() < np.clip((xr - 0.45) / 0.5, 0, 1):
            continue
        x = (cx[j] + off * g + amp[j] * np.sin(2 * math.pi * y / wl[j] + ph[j])
             + drift[j] * y + a * (y - y0) + smooth_noise(rng, nseg, 3) * 0.05)
        # height: the lock rounded (higher in its middle), hairs in it at
        # their depth, lifting a little where it waves
        r = np.clip(off * g / (wide[j] * 0.6), -1, 1)
        z = (0.9 * (1 - r ** 2) + rng.uniform(0, 0.35) + 0.15 * np.sin(2 * math.pi * y / wl[j] + ph[j] + 1.2)
             + smooth_noise(rng, nseg, 3) * 0.04)
        out.append(np.stack([x00 + x, y, np.maximum(z, 0.02)], 1))
    # Flyaways: a few hairs off the lie of the rest.
    for _ in range(cfg["fly"]):
        y0 = rng.uniform(0, L * 0.8); ln = rng.uniform(6, 18)
        a = rng.normal(0, 0.15)
        t = np.linspace(0, 1, nseg)
        x = rng.uniform(0, W) + np.sin(a) * ln * t + smooth_noise(rng, nseg, 2) * 0.3
        y = y0 + np.cos(a) * ln * t
        z = 0.9 + 0.6 * t
        out.append(np.stack([x00 + x, y, z], 1))
    return out

def build():
    bpy.ops.wm.read_factory_settings(use_empty=True)
    sc = bpy.context.scene
    sc.render.engine = 'CYCLES'
    sc.cycles.samples = int(os.environ.get('SAMPLES', 64))
    sc.cycles.use_denoising = True
    sc.render.film_transparent = True
    sc.render.filter_size = 1.0
    sc.render.resolution_x = TW * len(TILES)
    sc.render.resolution_y = TH
    sc.render.resolution_percentage = 100
    sc.render.image_settings.file_format = 'PNG'
    sc.render.image_settings.color_mode = 'RGBA'
    sc.render.image_settings.color_depth = '16'
    sc.view_settings.view_transform = 'Standard'
    sc.cycles.transparent_max_bounces = 64
    sc.cycles.max_bounces = 8
    cam_d = bpy.data.cameras.new('c'); cam_d.type = 'ORTHO'
    cam_d.ortho_scale = max(W * len(TILES), L)
    cam = bpy.data.objects.new('c', cam_d); sc.collection.objects.link(cam); sc.camera = cam
    cam.location = (W * len(TILES) / 2, L / 2, 50); cam.rotation_euler = (0, 0, 0)
    m = bpy.data.materials.new('hair')
    m.use_nodes = True; nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new('ShaderNodeOutputMaterial')
    MODE = os.environ.get('MODE', 'lit')
    if MODE == 'lit':
        hb = nt.nodes.new('ShaderNodeBsdfHairPrincipled')
        hb.parametrization = 'COLOR'
        hb.inputs['Color'].default_value = (0.8, 0.8, 0.8, 1)
        hb.inputs['Roughness'].default_value = 0.35
        hb.inputs['Radial Roughness'].default_value = 0.6
        nt.links.new(hb.outputs[0], o.inputs['Surface'])
        world = bpy.data.worlds.new('w'); sc.world = world
        world.use_nodes = True
        world.node_tree.nodes['Background'].inputs['Strength'].default_value = 0.15
        ld = bpy.data.lights.new('k', 'AREA'); ld.energy = float(os.environ.get('KEY', 200000)); ld.size = 80
        lo = bpy.data.objects.new('k', ld); sc.collection.objects.link(lo)
        lo.location = (W * len(TILES) / 2, -L * 1.5, 45)
        lo.rotation_euler = (math.radians(45), 0, 0)
    else:
        em = nt.nodes.new('ShaderNodeEmission')
        geo = nt.nodes.new('ShaderNodeNewGeometry')
        sep = nt.nodes.new('ShaderNodeSeparateXYZ')
        nt.links.new(geo.outputs['Tangent'], sep.inputs[0])
        def half(sock):
            n = nt.nodes.new('ShaderNodeMath'); n.operation = 'MULTIPLY_ADD'
            nt.links.new(sock, n.inputs[0]); n.inputs[1].default_value = 0.5; n.inputs[2].default_value = 0.5
            return n.outputs[0]
        comb = nt.nodes.new('ShaderNodeCombineXYZ')
        comb.inputs[0].default_value = 1.0
        nt.links.new(half(sep.outputs[0]), comb.inputs[1])
        nt.links.new(half(sep.outputs[1]), comb.inputs[2])
        nt.links.new(comb.outputs[0], em.inputs['Color'])
        nt.links.new(em.outputs[0], o.inputs['Surface'])
    for ti, cfg in enumerate(TILES):
        rng = np.random.default_rng(cfg["seed"])
        x00 = ti * W
        strands = lock_tile(rng, x00, cfg)
        kept = []
        for s in strands:
            ok = (s[:, 0] > x00 + 0.15) & (s[:, 0] < x00 + W - 0.15) & (s[:, 1] < L - 0.1) & (s[:, 1] > 0.05)
            idx = np.where(ok)[0]
            if len(idx) < 4:
                continue
            runs = np.split(idx, np.where(np.diff(idx) > 1)[0] + 1)
            r = max(runs, key=len)
            if len(r) >= 4:
                kept.append(s[r[0]:r[-1] + 1].copy())
        hc = bpy.data.hair_curves.new(f'h{ti}')
        hc.add_curves([len(s) for s in kept])
        pos = np.concatenate(kept).astype(np.float32)
        hc.attributes['position'].data.foreach_set('vector', pos.ravel())
        rad = hc.attributes.get('radius') or hc.attributes.new('radius', 'FLOAT', 'POINT')
        # (Thinner to its tip - only where it ends on the tile.)
        tt = np.concatenate([
            (np.clip((s[-1, 1] - s[:, 1]) / 6.0, 0, 1) ** 0.6 * 0.75 + 0.25) if s[-1, 1] < L - 0.5 else np.ones(len(s))
            for s in kept]).astype(np.float32)
        rad.data.foreach_set('value', 0.04 * tt)
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
        print('tile', ti, 'strands', len(kept))
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
