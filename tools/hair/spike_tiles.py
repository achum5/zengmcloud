# Render tiles of short straight hair gelled up into spikes, for hair cards,
# with Cycles: the picture the spiky cuts (spikes, faux hawks, messy short)
# are laid with. Two kinds side by side:
# - "spike": one clump of hair pulled to a point - wide at its roots along
#   the bottom of the tile, gathered to its tip at the top (a card standing
#   up out of his head is one spike; two crossed, seen from anywhere);
# - "base": short piecey hair lying along the card, rooted all over it (the
#   hair between and under the spikes, so no scalp shows through).
# Output as curl_tiles.py: R = lit shade, G/B = strand tangent, A = coverage
# (after merge.py). usage: MODE=lit|tan python spike_tiles.py out.png
import sys, json, math, os
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 512          # tile pixels
W, L = 10.0, 20.0          # tile size, mm (across, root->tip)
TILES = [
    dict(kind="spike", seed=41, hairs=420, root=0.8, tip=(0.82, 0.97), bend=0.08, fly=0.06),
    dict(kind="spike", seed=42, hairs=380, root=0.7, tip=(0.75, 0.95), bend=-0.12, fly=0.08),
    dict(kind="spike", seed=43, hairs=460, root=0.9, tip=(0.85, 0.98), bend=0.0, fly=0.05, split=True),
    dict(kind="spike", seed=44, hairs=400, root=0.75, tip=(0.7, 0.92), bend=0.15, fly=0.07),
    dict(kind="base", seed=51, clumps=200, len=(5.0, 11.0), n=(10, 18), rise=(0.5, 1.4), spread=0.3),
    dict(kind="base", seed=52, clumps=220, len=(4.0, 9.0), n=(8, 16), rise=(0.4, 1.2), spread=0.36),
    dict(kind="base", seed=53, clumps=190, len=(6.0, 12.0), n=(12, 20), rise=(0.6, 1.6), spread=0.26),
    dict(kind="base", seed=54, clumps=210, len=(5.0, 10.0), n=(10, 18), rise=(0.5, 1.3), spread=0.32),
]

def smooth_noise(rng, n, k=4):
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def spike_tile(rng, x00, cfg):
    """One spike: hairs rooted across the bottom of the tile, gathered to a
    point near its top - in two points if `split`."""
    out = []
    nseg = 50
    t = np.linspace(0, 1, nseg)
    mid = W / 2
    for _ in range(cfg["hairs"]):
        rx = mid + rng.uniform(-0.5, 0.5) * W * cfg["root"]
        ry = rng.uniform(-0.6, 0.6)
        tipx = mid + (rng.choice([-1, 1]) * W * 0.16 if cfg.get("split") else 0) + rng.normal(0, 0.25)
        tipy = L * rng.uniform(*cfg["tip"]) * (1 - 0.35 * abs(rx - mid) / (W / 2)) ** 1.2
        if rng.random() < cfg["fly"]:
            tipx += rng.normal(0, 1.4); tipy *= rng.uniform(0.6, 1.0)
        # (Gathered: toward its tip faster near the top - a point, not a fan.)
        g = t ** 0.7
        px = rx + (tipx - rx) * g + cfg["bend"] * W * np.sin(np.pi * t) + smooth_noise(rng, nseg, 3) * 0.06
        py = ry + (tipy - ry) * t
        # (A clump is round: hairs on its near side over its far side.)
        pz = 0.6 + (rng.uniform(-1, 1) * 0.9) * (1 - t) ** 0.8
        out.append(np.stack([x00 + px, py, pz], 1))
    return out

def base_tile(rng, x00, cfg):
    """Piecey clumps of short straight hair lying along +y (as short_tiles.py)."""
    out = []
    nseg = 40
    t = np.linspace(0, 1, nseg)
    for _ in range(cfg["clumps"]):
        rx = rng.uniform(0, W); ry = rng.uniform(-0.7 * L, L * 0.95)
        Lc = rng.uniform(*cfg["len"])
        ang = rng.normal(0, cfg["spread"])
        rise = rng.uniform(*cfg["rise"])
        ns = rng.integers(*cfg["n"])
        bend = rng.normal(0, 0.12)
        for s in range(ns):
            ox, oy = rng.normal(0, 0.35, 2)
            ln = Lc * rng.uniform(0.7, 1.05)
            gather = (1 - t ** 1.5 * 0.75)
            a = ang + bend * t + rng.normal(0, 0.05)
            px = rx + ox * gather + np.cumsum(np.r_[0, np.diff(t)] * ln * np.sin(a))
            py = ry + oy * gather + np.cumsum(np.r_[0, np.diff(t)] * ln * np.cos(a))
            pz = rise * np.sin(np.pi * np.minimum(1, t * 1.25)) * (1 - 0.35 * t) + rng.uniform(0, 0.4)
            px += smooth_noise(rng, nseg, 3) * 0.08
            py += smooth_noise(rng, nseg, 3) * 0.08
            out.append(np.stack([x00 + px, py, pz], 1))
    return out

def build():
    bpy.ops.wm.read_factory_settings(use_empty=True)
    sc = bpy.context.scene
    sc.render.engine = 'CYCLES'
    sc.cycles.samples = int(os.environ.get('SAMPLES', 96))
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
        hb.inputs['Roughness'].default_value = 0.45
        hb.inputs['Radial Roughness'].default_value = 0.6
        nt.links.new(hb.outputs[0], o.inputs['Surface'])
        world = bpy.data.worlds.new('w'); sc.world = world
        world.use_nodes = True
        world.node_tree.nodes['Background'].inputs['Strength'].default_value = 0.15
        ld = bpy.data.lights.new('k', 'AREA'); ld.energy = float(os.environ.get('KEY', 60000)); ld.size = 60
        lo = bpy.data.objects.new('k', ld); sc.collection.objects.link(lo)
        lo.location = (W * len(TILES) / 2, L * 2.5, 40)
        lo.rotation_euler = (math.radians(-50), 0, 0)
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
        strands = spike_tile(rng, x00, cfg) if cfg["kind"] == "spike" else base_tile(rng, x00, cfg)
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
        tt = np.concatenate([np.linspace(1, 0.0, len(s)) ** 0.5 * 0.8 + 0.2 for s in kept]).astype(np.float32)
        rad.data.foreach_set('value', 0.04 * tt)
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
        print('tile', ti, cfg["kind"], 'strands', len(kept))
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
