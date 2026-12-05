# Render coiled-lock hair tiles for hair cards with Cycles.
# Output: RGBA PNG atlas: R = occlusion among the strands, G/B = strand tangent in
# the card plane (x, y as 0.5 + 0.5 * t), A = coverage. Tiles side by side.
# usage: python curl_tiles.py out.png [tilesJSON]
import sys, json, math
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 512          # tile pixels
W, L = 14.0, 28.0          # tile size, mm (across, root->tip)
# Each tile: (seed, locks, length range, coil radius, pitch, strands per lock, spread at tip)
TILES = [
    dict(seed=1, locks=12, len=(0.55, 0.95), r=(0.8, 1.15), p=(2.0, 2.7), n=34, flare=0.35),
    dict(seed=2, locks=12, len=(0.50, 0.92), r=(0.9, 1.25), p=(2.2, 2.9), n=34, flare=0.45),
    dict(seed=3, locks=13, len=(0.60, 0.98), r=(0.8, 1.1), p=(1.9, 2.6), n=32, flare=0.35),
    dict(seed=4, locks=11, len=(0.45, 0.85), r=(0.9, 1.25), p=(2.2, 2.9), n=32, flare=0.5),
]
if len(sys.argv) > 2:
    TILES = json.loads(sys.argv[2])

def smooth_noise(rng, n, k=4):
    """Low-frequency noise along a strand, n samples, k bumps."""
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def lock_strands(rng, x0, cfg):
    """Strands of one coiled lock rooted at (x0, 0)."""
    Lk = L * rng.uniform(*cfg["len"])
    R = rng.uniform(*cfg["r"])
    P = rng.uniform(*cfg["p"])
    hand = 1 if rng.random() < 0.5 else -1
    ph0 = rng.uniform(0, 2 * math.pi)
    nseg = 220
    t = np.linspace(0, 1, nseg)
    # the lock's own wander and its coil's unevenness, shared by its hairs
    # (Each lock wanders and leans its own way, so its coils are seen at every
    # angle, not all as rings stacked up.)
    tame = 1 - 0.8 * cfg.get("tidy", 0.0)
    wander = (smooth_noise(rng, nseg, 3) * 1.6 + rng.normal(0, 0.3) * t * Lk) * tame
    wz = smooth_noise(rng, nseg, 3) * 1.4 + rng.uniform(-2.0, 2.0)
    pv = 1 + 0.22 * smooth_noise(rng, nseg, 5)
    rv = 1 + 0.25 * smooth_noise(rng, nseg, 4)
    out = []
    for s in range(cfg["n"]):
        # (Tidy: twisted, none of its hairs astray.)
        tidy = cfg.get("tidy", 0.0)
        stray = rng.random() < 0.12 * (1 - tidy)
        off = rng.normal(0, cfg.get("off", 0.22), 2)
        # (Twists: its hairs in so many plies, each wound round the others.)
        ply = cfg.get("ply", 0)
        dph = (2 * math.pi * (s % ply) / ply + rng.normal(0, 0.2)) if ply else rng.normal(0, 0.55)
        dr = rng.normal(0, 0.2 * (1 - 0.8 * tidy))
        root_y = rng.uniform(-1.5, 0.8)
        ln = Lk * rng.uniform(0.8 + 0.15 * tidy, 1.0)
        y = root_y + t * ln
        dist = np.cumsum(np.r_[0, np.diff(y)] / (P * pv))
        rr = (R + dr) * rv * (0.5 + 0.5 * np.minimum(1, t * 3)) * (1 + cfg["flare"] * t ** 2)
        # each hair drifts off the lock's phase toward its tip
        drift = smooth_noise(rng, nseg, 3) * (0.12 + 0.4 * t) * (3 if stray else 1) * cfg.get("drift", 1.0)
        a = ph0 + dph + drift + hand * 2 * math.pi * dist
        spread = 1 + cfg["flare"] * 2 * t ** 2
        x = x0 + wander + off[0] * spread + rr * np.cos(a)
        # (Its coils seen a little from above, as open loops: a lock's rings
        # face the camera tilted, not edge on.)
        z = wz + off[1] * spread + rr * np.sin(a) * 0.8
        yy = y + rr * np.sin(a) * 0.6
        x += smooth_noise(rng, nseg, 9) * 0.1 * (1 - tidy)
        z += smooth_noise(rng, nseg, 9) * 0.1 * (1 - tidy)
        out.append(np.stack([x, yy, z], 1))
    return out

def build():
    bpy.ops.wm.read_factory_settings(use_empty=True)
    sc = bpy.context.scene
    sc.render.engine = 'CYCLES'
    sc.cycles.samples = int(__import__('os').environ.get('SAMPLES', 96))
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
    sc.display_settings.display_device = 'sRGB'
    sc.sequencer_colorspace_settings.name = 'Non-Color' if hasattr(sc, 'sequencer_colorspace_settings') else None
    # camera: orthographic, looking down -z at the tiles laid side by side
    cam_d = bpy.data.cameras.new('c'); cam_d.type = 'ORTHO'
    cam_d.ortho_scale = max(W * len(TILES), L)
    cam = bpy.data.objects.new('c', cam_d); sc.collection.objects.link(cam); sc.camera = cam
    cam.location = (W * len(TILES) / 2, L / 2, 50); cam.rotation_euler = (0, 0, 0)
    sc.render.pixel_aspect_x = 1
    # material: lit white hair (its shading, its own shadows among it) in R;
    # its tangent (emission, a second render) in G/B
    m = bpy.data.materials.new('hair')
    nt = m.node_tree if m.node_tree else None
    if nt is None:
        m.use_nodes = True; nt = m.node_tree
    nt.nodes.clear()
    o = nt.nodes.new('ShaderNodeOutputMaterial')
    MODE = __import__('os').environ.get('MODE', 'lit')
    if MODE == 'lit':
        hb = nt.nodes.new('ShaderNodeBsdfHairPrincipled')
        hb.parametrization = 'COLOR'
        hb.inputs['Color'].default_value = (0.8, 0.8, 0.8, 1)
        hb.inputs['Roughness'].default_value = 0.55
        hb.inputs['Radial Roughness'].default_value = 0.7
        nt.links.new(hb.outputs[0], o.inputs['Surface'])
        # light: soft from out of the card and above it, the room round it
        world = bpy.data.worlds.new('w'); sc.world = world
        world.use_nodes = True
        world.node_tree.nodes['Background'].inputs['Strength'].default_value = 0.15
        ld = bpy.data.lights.new('k', 'AREA'); ld.energy = float(__import__('os').environ.get('KEY', 60000)); ld.size = 60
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
    # hair
    for ti, cfg in enumerate(TILES):
        rng = np.random.default_rng(cfg["seed"])
        strands = []
        n = cfg["locks"]
        for k in range(n):
            fx = min(0.97, max(0.03, (k + 0.5 + rng.uniform(-0.7, 0.7) * cfg.get('place', 1.0)) / n))
            x0 = ti * W + 1.4 + (W - 2.8) * fx
            side = 1 - abs(2 * fx - 1)
            c2 = dict(cfg); c2["len"] = tuple(v * (0.55 + 0.45 * side ** 0.6) for v in cfg["len"])
            strands += lock_strands(rng, x0, c2)
        # keep strands inside their tile (no spill into the next one)
        # keep each hair inside its tile: cut it where it leaves
        kept = []
        for s in strands:
            ok = (s[:, 0] > ti * W + 0.3) & (s[:, 0] < (ti + 1) * W - 0.3) & (s[:, 1] < L - 0.2)
            bad = np.where(~ok)[0]
            end = bad[0] if len(bad) else len(s)
            if end >= 8:
                kept.append(s[:end].copy())
        strands = kept
        for s in strands:
            s[:, 1] = np.maximum(s[:, 1], 0.05)
        hc = bpy.data.hair_curves.new(f'h{ti}')
        hc.add_curves([len(s) for s in strands])
        pos = np.concatenate(strands).astype(np.float32)
        hc.attributes['position'].data.foreach_set('vector', pos.ravel())
        rad = hc.attributes.get('radius') or hc.attributes.new('radius', 'FLOAT', 'POINT')
        tt = np.concatenate([np.linspace(1, 0.0, len(s)) ** 0.5 * 0.9 + 0.1 for s in strands]).astype(np.float32)
        # (Its hairs so much thicker: a twist's, matted together.)
        rad.data.foreach_set('value', 0.065 * cfg.get('rad', 1.0) * tt)
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
    # a dark card behind, never seen (only for AO to find nothing: keep empty)
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
