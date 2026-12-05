# Render short-hair tiles for hair cards with Cycles: a carpet of short hair
# lying over a card, rooted all over it (so a card of any length shows hair
# root to tip all along it). Two kinds:
# - "straight": small piecey clumps of straight hair lying along the card,
#   tips gathered (a textured crop);
# - "coil": tight little coils, brushed along the card (short afro-textured
#   hair: a fine pebbled grain, not lines).
# Output as curl_tiles.py: R = lit shade, G/B = strand tangent, A = coverage
# (after merge.py). Tiles side by side, straight first, then coiled.
# usage: MODE=lit|tan python short_tiles.py out.png [tilesJSON]
import sys, json, math, os
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 256          # tile pixels
W, L = 12.0, 12.0          # tile size, mm (across, root->tip)
TILES = [
    dict(kind="straight", seed=11, clumps=280, len=(4.0, 9.0), n=(10, 18), rise=(0.5, 1.4), spread=0.28),
    dict(kind="straight", seed=12, clumps=300, len=(3.5, 8.0), n=(8, 16), rise=(0.4, 1.2), spread=0.34),
    dict(kind="straight", seed=13, clumps=260, len=(5.0, 10.0), n=(12, 20), rise=(0.6, 1.6), spread=0.24),
    dict(kind="straight", seed=14, clumps=290, len=(4.0, 9.0), n=(10, 18), rise=(0.5, 1.3), spread=0.3),
    dict(kind="coil", seed=21, coils=850, len=(1.6, 3.4), r=(0.18, 0.32), p=(0.42, 0.7), n=(3, 5), lean=(0.9, 1.25)),
    dict(kind="coil", seed=22, coils=900, len=(1.4, 3.0), r=(0.16, 0.3), p=(0.38, 0.62), n=(3, 5), lean=(0.95, 1.3)),
    dict(kind="coil", seed=23, coils=820, len=(1.8, 3.8), r=(0.2, 0.34), p=(0.45, 0.75), n=(3, 5), lean=(0.85, 1.2)),
    dict(kind="coil", seed=24, coils=880, len=(1.5, 3.2), r=(0.17, 0.3), p=(0.4, 0.68), n=(3, 5), lean=(0.9, 1.3)),
]
if len(sys.argv) > 2:
    TILES = json.loads(sys.argv[2])

def smooth_noise(rng, n, k=4):
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def straight_tile(rng, x00, cfg):
    """Piecey clumps of short straight hair lying along +y."""
    out = []
    nseg = 40
    t = np.linspace(0, 1, nseg)
    for _ in range(cfg["clumps"]):
        # (Rooted anywhere, even before the tile: its hair comes in from
        # above it, so the tile's top is as covered as the rest.)
        rx = rng.uniform(0, W); ry = rng.uniform(-0.7 * L, L * 0.95)
        Lc = rng.uniform(*cfg["len"])
        ang = rng.normal(0, cfg["spread"])
        rise = rng.uniform(*cfg["rise"])
        ns = rng.integers(*cfg["n"])
        dx, dy = math.sin(ang), math.cos(ang)
        bend = rng.normal(0, 0.12)
        for s in range(ns):
            ox, oy = rng.normal(0, 0.35, 2)
            ln = Lc * rng.uniform(0.7, 1.05)
            # each hair from its own root toward the clump's tip (gathered)
            gather = (1 - t ** 1.5 * 0.75)
            a = ang + bend * t + rng.normal(0, 0.05)
            px = rx + ox * gather + np.cumsum(np.r_[0, np.diff(t)] * ln * np.sin(a))
            py = ry + oy * gather + np.cumsum(np.r_[0, np.diff(t)] * ln * np.cos(a))
            # up out of the scalp, then lying down along it
            pz = rise * np.sin(np.pi * np.minimum(1, t * 1.25)) * (1 - 0.35 * t) + rng.uniform(0, 0.4)
            px += smooth_noise(rng, nseg, 3) * 0.08
            py += smooth_noise(rng, nseg, 3) * 0.08
            out.append(np.stack([x00 + px, py, pz], 1))
    return out

def coil_tile(rng, x00, cfg):
    """Tight small coils, each leaning along +y (brushed)."""
    out = []
    nseg = 70
    t = np.linspace(0, 1, nseg)
    for _ in range(cfg["coils"]):
        rx = rng.uniform(0, W); ry = rng.uniform(-0.25 * L, L)
        Lk = rng.uniform(*cfg["len"])
        R = rng.uniform(*cfg["r"]); P = rng.uniform(*cfg["p"])
        lean = rng.uniform(*cfg["lean"])          # radians off straight up
        az = rng.normal(0, 0.45)                  # which way it leans (about +y)
        hand = 1 if rng.random() < 0.5 else -1
        ph0 = rng.uniform(0, 2 * math.pi)
        # axis of the coil
        ax = np.array([math.sin(lean) * math.sin(az), math.sin(lean) * math.cos(az), math.cos(lean)])
        e1 = np.cross(ax, [0, 0, 1.0]); e1 = e1 / (np.linalg.norm(e1) + 1e-9)
        e2 = np.cross(ax, e1)
        ns = rng.integers(*cfg["n"])
        for s in range(ns):
            ln = Lk * rng.uniform(0.75, 1.0)
            dph = rng.normal(0, 0.6)
            rr = R * (0.6 + 0.4 * np.minimum(1, t * 4)) * rng.uniform(0.85, 1.15)
            a = ph0 + dph + hand * 2 * math.pi * (t * ln / P)
            base = np.array([rx, ry, 0.0]) + rng.normal(0, 0.06, 3) * [1, 1, 0]
            pts = base + (t * ln)[:, None] * ax + (rr * np.cos(a))[:, None] * e1 + (rr * np.sin(a))[:, None] * e2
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
        hb.inputs['Roughness'].default_value = 0.5
        hb.inputs['Radial Roughness'].default_value = 0.7
        nt.links.new(hb.outputs[0], o.inputs['Surface'])
        world = bpy.data.worlds.new('w'); sc.world = world
        world.use_nodes = True
        world.node_tree.nodes['Background'].inputs['Strength'].default_value = 0.15
        ld = bpy.data.lights.new('k', 'AREA'); ld.energy = float(os.environ.get('KEY', 60000)); ld.size = 60
        lo = bpy.data.objects.new('k', ld); sc.collection.objects.link(lo)
        lo.location = (W * len(TILES) / 2, L * 4, 40)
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
        strands = straight_tile(rng, x00, cfg) if cfg["kind"] == "straight" else coil_tile(rng, x00, cfg)
        # keep each hair inside its tile: cut where it leaves (or before it
        # comes in, from above the tile)
        kept = []
        for s in strands:
            ok = (s[:, 0] > x00 + 0.15) & (s[:, 0] < x00 + W - 0.15) & (s[:, 1] < L - 0.1) & (s[:, 1] > 0.05)
            idx = np.where(ok)[0]
            if len(idx) < 4:
                continue
            # the longest run inside
            runs = np.split(idx, np.where(np.diff(idx) > 1)[0] + 1)
            r = max(runs, key=len)
            if len(r) >= 4:
                kept.append(s[r[0]:r[-1] + 1].copy())
        hc = bpy.data.hair_curves.new(f'h{ti}')
        hc.add_curves([len(s) for s in kept])
        pos = np.concatenate(kept).astype(np.float32)
        hc.attributes['position'].data.foreach_set('vector', pos.ravel())
        rad = hc.attributes.get('radius') or hc.attributes.new('radius', 'FLOAT', 'POINT')
        thick = 0.042 if cfg["kind"] == "coil" else 0.038
        tt = np.concatenate([np.linspace(1, 0.0, len(s)) ** 0.5 * 0.8 + 0.2 for s in kept]).astype(np.float32)
        rad.data.foreach_set('value', thick * tt)
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
        print('tile', ti, cfg["kind"], 'strands', len(kept))
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
