# Render tiles of tightly coiled (kinky, type 4) hair for hair cards with
# Cycles: the picture the big coiled cuts (afros, high tops) are laid with.
# A card's worth of hair seen from out of the mass of it: a carpet of fine
# zig-zag coils rooted all along the card, in little clusters (an afro's
# texture up close: no locks, no shine bands - a soft, matte nap), its far
# end ragged (the fuzz at the edge of the cut). Output as curl_tiles.py:
# R = lit shade, G/B = strand tangent, A = coverage (after merge.py).
# usage: MODE=lit|tan python coily_tiles.py out.png [tilesJSON]
import sys, json, math, os
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 512          # tile pixels
W, L = 12.0, 24.0          # tile size, mm (across, root->tip)
# Each tile: seed, clusters, hairs a cluster, hair length (mm), coil radius,
# pitch (mm a turn), how far the hairs wander off the way the card runs,
# how far from its end the ragged edge starts (fraction of the tile).
TILES = [
    dict(seed=31, clusters=420, n=(3, 6), len=(2.5, 5.5), r=(0.22, 0.36), p=(0.45, 0.75), spread=1.5, rise=(0.35, 1.0), rag=0.8),
    dict(seed=32, clusters=440, n=(3, 6), len=(2.2, 5.0), r=(0.2, 0.34), p=(0.4, 0.7), spread=1.7, rise=(0.35, 1.0), rag=0.78),
    dict(seed=33, clusters=400, n=(3, 7), len=(2.8, 6.0), r=(0.24, 0.38), p=(0.5, 0.8), spread=1.4, rise=(0.3, 0.9), rag=0.82),
    dict(seed=34, clusters=430, n=(3, 6), len=(2.2, 5.2), r=(0.2, 0.35), p=(0.42, 0.72), spread=1.8, rise=(0.4, 1.1), rag=0.75),
]
if len(sys.argv) > 2:
    TILES = json.loads(sys.argv[2])

def smooth_noise(rng, n, k=4):
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def coily_tile(rng, x00, cfg):
    """Clusters of fine kinky coils, rooted all over the card, running
    roughly along +y and up out of it, wandering; ends ragged near y = L."""
    out = []
    nseg = 90
    t = np.linspace(0, 1, nseg)
    for _ in range(cfg["clusters"]):
        # (Rooted anywhere, even before the tile, so its top is as covered
        # as the rest; fewer rooted toward its far end - its ragged edge.)
        rx = rng.uniform(-0.5, W + 0.5)
        ry = rng.uniform(-0.35 * L, L * cfg["rag"])
        az = rng.normal(0, cfg["spread"])           # which way it runs, off +y
        Lc = rng.uniform(*cfg["len"])
        rise = rng.uniform(*cfg['rise'])             # up out of the card (radians)
        R = rng.uniform(*cfg["r"]); P = rng.uniform(*cfg["p"])
        hand = 1 if rng.random() < 0.5 else -1
        ph0 = rng.uniform(0, 2 * math.pi)
        # (The cluster's own axis wanders: kinky hair zig-zags, no straight run.)
        wx = smooth_noise(rng, nseg, 4) * 0.5
        wy = smooth_noise(rng, nseg, 4) * 0.3
        ns = rng.integers(*cfg["n"])
        for s in range(ns):
            ln = Lc * rng.uniform(0.7, 1.05)
            off = rng.normal(0, 0.35, 2)
            a_az = az + rng.normal(0, 0.25)
            dx, dy = math.sin(a_az), math.cos(a_az)
            # axis of the hair: along the card, rising out of it, then lying
            d = t * ln
            ax = np.stack([dx * d * math.cos(rise), dy * d * math.cos(rise), np.sin(rise) * d * (1 - 0.4 * t)], 1)
            # coil round it: e1 across the axis in the card plane, e2 out of it
            e1 = np.array([dy, -dx, 0.0]); e2 = np.array([0, 0, 1.0])
            # (Kinks: the phase speeds and stalls, the radius jumps - a z
            # pattern, not a spring.)
            kink = np.cumsum(np.abs(1 + 0.8 * smooth_noise(rng, nseg, 12))) / nseg
            ph = ph0 + rng.normal(0, 0.7) + hand * 2 * math.pi * kink * ln / P
            rr = R * rng.uniform(0.8, 1.2) * (1 + 0.35 * smooth_noise(rng, nseg, 9)) * np.minimum(1, 0.4 + t * 3)
            pts = np.array([rx + off[0], ry + off[1], 0.05])[None] + ax
            pts += (rr * np.cos(ph))[:, None] * e1[None] + (rr * np.sin(ph) * 0.8)[:, None] * e2[None]
            pts[:, 0] += wx * t * 1.5
            pts[:, 1] += wy * t * 1.5
            pts[:, 2] = np.maximum(pts[:, 2], 0.02)
            pts[:, 0] += x00
            out.append(pts)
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
        # (Coiled hair is matte: rough, its sheen broken up.)
        hb.inputs['Roughness'].default_value = 0.7
        hb.inputs['Radial Roughness'].default_value = 0.85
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
        strands = coily_tile(rng, x00, cfg)
        # keep each hair inside its tile: the longest run of it inside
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
        tt = np.concatenate([np.linspace(1, 0.0, len(s)) ** 0.5 * 0.7 + 0.3 for s in kept]).astype(np.float32)
        rad.data.foreach_set('value', float(os.environ.get('THICK', 0.036)) * tt)
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
        print('tile', ti, 'strands', len(kept))
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
