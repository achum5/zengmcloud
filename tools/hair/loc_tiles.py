# Render tiles of locs and braids, for hair cards, with Cycles: the picture
# the knotted cuts (dreads, cornrows) are laid with ("knots"). Two kinds
# side by side:
# - "loc": one loc (a dreadlock) seen side on - its hairs matted round and
#   round it into a rope, frizz standing off it, its end rounded; rooted
#   along the bottom of the tile, its end at the top (two cards round it,
#   each half of it, are the whole rope, seen from anywhere);
# - "braid": a three-strand plait seen from above, lying along the tile -
#   the same twice along it, so card after card of it is one braid, no
#   seam (a cornrow).
# Output as curl_tiles.py: R = lit shade, G/B = strand tangent, A = coverage
# (after merge.py). usage: MODE=lit|tan python loc_tiles.py out.png
import sys, math, os
import numpy as np
import bpy

OUT = sys.argv[1]
TW, TH = 256, 512          # tile pixels
W, L = 10.0, 20.0          # tile size, mm (across, root->tip)
TILES = [
    # (Its rope, the same at the top of the tile as at the bottom - card
    # after card along a loc, no seam: whole twists to the tile.)
    dict(kind="loc", seed=61, r=3.4, twist=2, hairs=900, frizz=0.10, wob=0.35, seam=True),
    dict(kind="loc", seed=62, r=3.2, twist=2, hairs=880, frizz=0.13, wob=0.45, seam=True),
    # (Its end, rounded off.)
    dict(kind="loc", seed=63, r=3.5, twist=1.6, hairs=950, frizz=0.08, wob=0.25),
    dict(kind="loc", seed=64, r=3.2, twist=2.1, hairs=880, frizz=0.12, wob=0.45),
    dict(kind="braid", seed=71, a=2.7, b=1.1, rb=1.7, hairs=300, frizz=0.05),
    dict(kind="braid", seed=72, a=2.9, b=1.2, rb=1.75, hairs=280, frizz=0.08),
]

def smooth_noise(rng, n, k=4):
    c = rng.normal(0, 1, k + 3)
    xs = np.linspace(0, k, n)
    i = np.floor(xs).astype(int); f = xs - i; f = f * f * (3 - 2 * f)
    return c[i] * (1 - f) + c[i + 1] * f

def loc_tile(rng, x00, cfg):
    """A loc: hairs wound round and round its middle, now this side of it,
    now that - matted into a rope; a little lumpy along it; its end round."""
    out = []
    nseg = 90
    t = np.linspace(0, 1, nseg)
    mid = W / 2
    # (The rope's middle wanders a little; it is fatter here, thinner there
    # - the same again a tile along, if seamless.)
    ys = np.linspace(-L, 2 * L, 3 * nseg)
    ph = rng.uniform(0, 2 * math.pi, 4)
    cxs = mid + cfg["wob"] * (np.sin(2 * math.pi * ys / L + ph[0]) * 0.7 + np.sin(4 * math.pi * ys / L + ph[1]) * 0.3)
    fats = 1 + 0.07 * (np.sin(2 * math.pi * ys / L + ph[2]) + 0.5 * np.sin(6 * math.pi * ys / L + ph[3]))
    seam = cfg.get("seam")
    for _ in range(cfg["hairs"]):
        y0 = rng.uniform(-0.6, 1.0) * L
        ln = rng.uniform(0.25, 0.7) * L
        th0 = rng.uniform(0, 2 * math.pi)
        dirn = rng.choice([-1, 1])
        tw = cfg["twist"] * (1 if seam else rng.uniform(0.7, 1.3))
        rk = np.sqrt(rng.uniform(0.35, 1.0))
        fz = smooth_noise(rng, nseg, 6)
        for shift in ((-L, 0.0, L) if seam else (0.0,)):
            y = y0 + t * ln + shift
            th = th0 + dirn * tw * 2 * math.pi * (y / L)
            # (Down in it or at its surface; its end rounded off.)
            rr = cfg["r"] * rk * np.interp(y, ys, fats)
            if not seam:
                endk = np.clip((L * 0.97 - y) / (cfg["r"] * 1.1), 0, 1)
                rr = rr * np.sqrt(np.clip(1 - (1 - endk) ** 2, 0, 1))
            rr = rr + np.abs(fz) * cfg["frizz"] * 3
            xx = np.interp(y, ys, cxs) + rr * np.cos(th)
            zz = rr * np.sin(th)
            out.append(np.stack([x00 + xx, y, 1.0 + zz], 1))
    # (Frizz: short hairs standing off it, here and there.)
    for _ in range(int(cfg["hairs"] * cfg["frizz"] * 0.7)):
        y = rng.uniform(0, 0.95) * L
        th = rng.uniform(0, 2 * math.pi)
        ln = rng.uniform(0.4, 1.1)
        s = np.linspace(0, 1, 12)
        r0 = cfg["r"] * 0.85
        # (Kinked, not a straight needle.)
        xx = mid + (r0 + s * ln) * math.cos(th) + np.sin(s * 9 + th) * 0.15
        yy = y + s * rng.normal(0, 0.6) + np.cos(s * 9) * 0.15
        zz = (r0 + s * ln) * math.sin(th)
        out.append(np.stack([x00 + xx, yy, 1.0 + zz], 1))
    return out

def braid_tile(rng, x00, cfg):
    """A three-strand plait lying along the tile: each strand over one, under
    the next - the same twice along it (so cards of it meet without a
    seam); each strand a bundle of hairs."""
    out = []
    nseg = 160
    P = L / 2
    mid = W / 2
    for i in range(3):
        ph = 2 * math.pi * i / 3
        for _ in range(cfg["hairs"]):
            y = np.linspace(-0.12 * L, 1.12 * L, nseg)
            ang = 2 * math.pi * y / P + ph
            # (Within its strand: so far off its middle, a little twisted.)
            ox, oz = rng.normal(0, cfg["rb"] * 0.45, 2)
            tw = 2 * math.pi * y / (P * 0.5)
            dx = ox * np.cos(tw) - oz * np.sin(tw)
            dz = ox * np.sin(tw) + oz * np.cos(tw)
            xx = mid + cfg["a"] * np.sin(ang) + dx + smooth_noise(rng, nseg, 8) * cfg["frizz"]
            zz = cfg["b"] * np.sin(2 * ang) + dz * 0.6 + 2.0
            out.append(np.stack([x00 + xx, y, zz], 1))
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
        hb.inputs['Roughness'].default_value = 0.55
        hb.inputs['Radial Roughness'].default_value = 0.7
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
        strands = loc_tile(rng, x00, cfg) if cfg["kind"] == "loc" else braid_tile(rng, x00, cfg)
        kept = []
        braid = cfg["kind"] == "braid" or cfg.get("seam")
        for s in strands:
            # (Inside its tile across; a braid's ends run on past the top and
            # bottom of it - cut there by the picture's edge, no gap.)
            ok = (s[:, 0] > x00 + 0.15) & (s[:, 0] < x00 + W - 0.15)
            if not braid:
                ok &= (s[:, 1] < L - 0.1) & (s[:, 1] > 0.02)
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
        rad.data.foreach_set('value', np.full(len(pos), 0.05, np.float32))
        hc.materials.append(m)
        ob = bpy.data.objects.new(f'h{ti}', hc); sc.collection.objects.link(ob)
        print('tile', ti, cfg["kind"], 'strands', len(kept))
    sc.render.filepath = OUT
    bpy.ops.render.render(write_still=True)

build()
print('wrote', OUT)
