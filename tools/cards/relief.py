# Trading cards in Blender: a card face is painted as a few maps (color, how
# far each part stands up, how shiny, what is metal), built as a relief and
# lit in a small photo studio, and Cycles renders what the game draws:
#
#   art    the parts that never change (card stock, wood, foil plates, chrome)
#   light  the shading and gloss laid over the parts that do (team colors,
#          the player's picture), as a black-and-white picture with alpha
#   foil   the shiny versions' foil, lit from three sides for the tilt
#
# The painting is numpy (below), the light is Blender's.
import math
import os

import bpy
import numpy as np
from PIL import Image

W, H = 250, 350  # a card, in the game's card units
U = 0.01  # one card unit in Blender units
DRAFT = bool(os.environ.get("CARDS_DRAFT"))  # a quick, rough pass
# Renders already in the work folder are used again: to change only how a
# render is laid over the printing or saved.
REUSE = bool(os.environ.get("CARDS_REUSE"))
RES = 1.6 if DRAFT else 3.2  # render pixels per card unit (800 x 1120)
SUPER = 2  # the painted maps are this many times finer than the render


# ---------------------------------------------------------------- painting --


class Canvas:
	"""The card-unit spot of every texel of a painting: a whole card, or a
	smaller patch (a tile of paper grain)."""

	def __init__(self, w=W, h=H, res=RES * SUPER):
		self.res = res
		self.W = w
		self.H = h
		self.w = round(w * res)
		self.h = round(h * res)
		xs = (np.arange(self.w, dtype=np.float32) + 0.5) / res
		ys = (np.arange(self.h, dtype=np.float32) + 0.5) / res
		self.x, self.y = np.meshgrid(xs, ys)
		self.px = 1 / res  # a texel, in card units

	def zeros(self, channels=None, value=0.0):
		shape = (self.h, self.w) if channels is None else (self.h, self.w, channels)
		return np.full(shape, value, dtype=np.float32)


def smooth(t):
	t = np.clip(t, 0, 1)
	return t * t * (3 - 2 * t)


def sd_rrect(c, x, y, w, h, r=0.0):
	"""Distance to a rounded rectangle (negative inside), in card units."""
	qx = np.abs(c.x - (x + w / 2)) - (w / 2 - r)
	qy = np.abs(c.y - (y + h / 2)) - (h / 2 - r)
	outside = np.hypot(np.maximum(qx, 0), np.maximum(qy, 0))
	return outside + np.minimum(np.maximum(qx, qy), 0) - r


def sd_circle(c, x, y, r):
	return np.hypot(c.x - x, c.y - y) - r


def sd_poly(c, pts):
	"""Distance to a polygon (negative inside), points in card units."""
	px, py = c.x, c.y
	d = np.full(px.shape, 1e12, dtype=np.float32)
	inside = np.zeros(px.shape, dtype=bool)
	n = len(pts)
	for i in range(n):
		ax, ay = pts[i]
		bx, by = pts[(i + 1) % n]
		ex, ey = bx - ax, by - ay
		wx, wy = px - ax, py - ay
		t = np.clip((wx * ex + wy * ey) / (ex * ex + ey * ey), 0, 1)
		d = np.minimum(d, (wx - ex * t) ** 2 + (wy - ey * t) ** 2)
		cond = (ay > py) != (by > py)
		with np.errstate(divide="ignore", invalid="ignore"):
			xi = ax + (py - ay) * ex / (ey if ey != 0 else 1e-9)
		inside ^= cond & (px < xi)
	d = np.sqrt(d)
	return np.where(inside, -d, d)


def cover(c, sd, soft=None):
	"""How much of each texel a shape covers."""
	soft = c.px if soft is None else soft
	return np.clip(0.5 - sd / soft, 0, 1)


def raised(sd, height, bevel):
	"""A plate standing `height` up, its edge rounded over `bevel` units."""
	return height * smooth(-sd / bevel)


def noise(c, cell, seed=0, octaves=1, gain=0.5, stretch=(1.0, 1.0), wrap=False):
	"""Smooth noise in 0..1 with blobs about `cell` card units across. `wrap`
	makes it meet itself at the canvas's edges, for a tile."""
	rng = np.random.default_rng(seed)
	out = np.zeros((c.h, c.w), dtype=np.float32)
	amp, total = 1.0, 0.0
	for o in range(octaves):
		size = cell / (2**o)
		gw = max(2, round(c.W / (size * stretch[0])))
		gh = max(2, round(c.H / (size * stretch[1])))
		if wrap:
			grid = np.tile(rng.random((gh, gw), dtype=np.float32), (3, 3))
			img = Image.fromarray(grid, mode="F").resize((c.w * 3, c.h * 3), Image.BICUBIC)
			layer = np.asarray(img, dtype=np.float32)[c.h : 2 * c.h, c.w : 2 * c.w]
		else:
			grid = rng.random((gh + 2, gw + 2), dtype=np.float32)
			img = Image.fromarray(grid, mode="F").resize((c.w, c.h), Image.BICUBIC)
			layer = np.asarray(img, dtype=np.float32)
		out += amp * layer
		total += amp
		amp *= gain
	return np.clip(out / total, 0, 1)


def cells(c, size, seed=0, jitter=0.9):
	"""The card cut into cells about `size` across: for every texel, which
	cell it is in, that cell's middle, and how far it is from the middle."""
	rng = np.random.default_rng(seed)
	gw, gh = int(c.W / size) + 3, int(c.H / size) + 3
	jx = rng.random((gh, gw), dtype=np.float32)
	jy = rng.random((gh, gw), dtype=np.float32)
	ci = np.floor(c.x / size).astype(np.int32) + 1
	cj = np.floor(c.y / size).astype(np.int32) + 1
	best = np.full(c.x.shape, 1e12, dtype=np.float32)
	index = np.zeros(c.x.shape, dtype=np.int32)
	mx = np.zeros(c.x.shape, dtype=np.float32)
	my = np.zeros(c.x.shape, dtype=np.float32)
	for dj in (-1, 0, 1):
		for di in (-1, 0, 1):
			ii = np.clip(ci + di, 0, gw - 1)
			jj = np.clip(cj + dj, 0, gh - 1)
			sx = (ii - 1 + 0.5 + (jx[jj, ii] - 0.5) * jitter) * size
			sy = (jj - 1 + 0.5 + (jy[jj, ii] - 0.5) * jitter) * size
			d = (c.x - sx) ** 2 + (c.y - sy) ** 2
			m = d < best
			best = np.where(m, d, best)
			index = np.where(m, jj * gw + ii, index)
			mx = np.where(m, sx, mx)
			my = np.where(m, sy, my)
	return index, mx, my, np.sqrt(best)


def hsv(h, s, v):
	"""Hue, saturation, value (arrays, 0..1) as linear RGB."""
	h = (np.asarray(h, dtype=np.float32) % 1.0) * 6
	k = lambda n: np.clip(np.abs(((n + h) % 6) - 3) - 1, 0, 1)
	rgb = np.stack([k(0), k(4), k(2)], axis=-1)
	s = np.asarray(s, dtype=np.float32)[..., None]
	v = np.asarray(v, dtype=np.float32)[..., None]
	return srgb_to_linear(1 - s * (1 - rgb)) * v


def blur(a, radius_px):
	"""A soft blur (three box passes), any number of channels."""
	if radius_px < 0.5:
		return a
	r = max(1, round(radius_px))
	out = a.astype(np.float32)
	for axis in (0, 1):
		for _ in range(3):
			pad = [(0, 0)] * out.ndim
			pad[axis] = (r, r)
			p = np.pad(out, pad, mode="edge")
			cs = np.cumsum(p, axis=axis, dtype=np.float64)
			zero = np.zeros_like(np.take(cs, [0], axis=axis))
			cs = np.concatenate([zero, cs], axis=axis)
			n = out.shape[axis]
			hi = np.take(cs, np.arange(2 * r + 1, 2 * r + 1 + n), axis=axis)
			lo = np.take(cs, np.arange(0, n), axis=axis)
			out = ((hi - lo) / (2 * r + 1)).astype(np.float32)
	return out


def srgb_to_linear(v):
	v = np.asarray(v, dtype=np.float32)
	return np.where(v <= 0.04045, v / 12.92, ((v + 0.055) / 1.055) ** 2.4)


def linear_to_srgb(v):
	v = np.clip(v, 0, None)
	return np.where(v <= 0.0031308, v * 12.92, 1.055 * v ** (1 / 2.4) - 0.055)


def hex_linear(code):
	code = code.lstrip("#")
	return srgb_to_linear([int(code[i : i + 2], 16) / 255 for i in (0, 2, 4)])


class Face:
	"""One card face's maps. Everything starts as plain coated card stock that
	the game colors (`fixed` 0); paint `fixed` 1 where the render is the art."""

	def __init__(self, c):
		self.c = c
		self.color = c.zeros(3, 0.8)  # linear
		self.height = c.zeros()  # card units, macro relief (real geometry)
		self.micro = c.zeros()  # card units, fine relief (bump)
		self.rough = c.zeros(value=0.45)
		self.metal = c.zeros()
		self.coat = c.zeros()  # clear lacquer over the top
		self.aniso = c.zeros()  # brushed, along the card's width
		self.fixed = c.zeros()
		# For the light: printing that is lighter or darker than the color
		# under it (paper flecks, wear), and where the shading and the gloss
		# are laid if not just off the art (None).
		self.tone = c.zeros(value=1.0)
		self.shade = None
		self.glint = None

	def paint(self, mask, **values):
		for key, value in values.items():
			target = getattr(self, key)
			if target.ndim == 3:
				m = mask[..., None]
				value = np.asarray(value, dtype=np.float32)
				if value.ndim == 1:
					value = value[None, None, :]
			else:
				m = mask
			target[...] = target * (1 - m) + value * m


# ----------------------------------------------------------------- Blender --


def _image(name, array):
	"""A float, non-color Blender image from a top-down numpy array."""
	a = np.asarray(array, dtype=np.float32)
	if a.ndim == 2:
		a = np.repeat(a[..., None], 3, axis=2)
	h, w = a.shape[:2]
	rgba = np.ones((h, w, 4), dtype=np.float32)
	rgba[..., : a.shape[2]] = a
	img = bpy.data.images.new(name, w, h, alpha=False, float_buffer=True)
	img.colorspace_settings.name = "Non-Color"
	img.pixels.foreach_set(rgba[::-1].ravel())
	img.pack()
	return img


def _relief_mesh(name, height_corners, cw, ch):
	"""A grid over the card, each corner lifted to its height."""
	ny, nx = height_corners.shape
	xs = (np.linspace(0, cw, nx, dtype=np.float32) - cw / 2) * U
	ys = (ch / 2 - np.linspace(0, ch, ny, dtype=np.float32)) * U
	gx, gy = np.meshgrid(xs, ys)
	co = np.stack([gx, gy, height_corners * U], axis=-1).reshape(-1, 3)
	i = np.arange((ny - 1) * (nx - 1), dtype=np.int32)
	row, col = i // (nx - 1), i % (nx - 1)
	a = row * nx + col
	quads = np.stack([a, a + nx, a + nx + 1, a + 1], axis=1).ravel()
	me = bpy.data.meshes.new(name)
	me.vertices.add(co.shape[0])
	me.vertices.foreach_set("co", co.ravel())
	me.loops.add(quads.size)
	me.loops.foreach_set("vertex_index", quads)
	me.polygons.add(i.size)
	me.polygons.foreach_set("loop_start", np.arange(0, quads.size, 4, dtype=np.int32))
	me.polygons.foreach_set("use_smooth", np.ones(i.size, dtype=bool))
	uv = me.uv_layers.new(name="card")
	u = (co[:, 0] / U + cw / 2) / cw
	v = (co[:, 1] / U + ch / 2) / ch
	uvs = np.stack([u[quads], v[quads]], axis=1).ravel()
	uv.data.foreach_set("uv", uvs)
	me.update(calc_edges=True)
	me.validate()
	ob = bpy.data.objects.new(name, me)
	bpy.context.scene.collection.objects.link(ob)
	return ob


def default_panel(x, y, band=1.0, at=0.0, width=28.0, angle=35.0):
	"""What the overhead panel gives off, by the card-unit spot under it: dim,
	a soft glow toward the top left, and one bright band across (the streak of
	gloss a flat card shows), `at` card units off the card's middle."""
	t = math.radians(angle)
	across = (x - W / 2) * math.sin(t) + (y - H / 2) * math.cos(t)
	glow = 0.06 + 0.34 * np.exp(-(((x - 20) / 260) ** 2 + ((y - 30) / 300) ** 2))
	return glow + band * 2.4 * np.exp(-(((across - at) / width) ** 2))


PANEL = 500.0  # the panel reaches this many card units each way from the middle


def _studio(scene, cw, ch, panel=default_panel, key=1.0, ambient=0.3):
	"""The light: a big panel straight overhead (a flat, shiny card mirrors the
	spot right above each point, so what the panel gives off is the gloss), a
	softbox off the top left that rakes across whatever stands up, and a little
	light from everywhere."""
	cam = bpy.data.cameras.new("cam")
	cam.type = "ORTHO"
	cam.sensor_fit = "VERTICAL"
	cam.ortho_scale = ch * U
	cam.clip_end = 50
	ob = bpy.data.objects.new("cam", cam)
	ob.location = (0, 0, 6)
	scene.collection.objects.link(ob)
	scene.camera = ob

	n = 1024
	t = (np.arange(n, dtype=np.float32) + 0.5) / n * 2 * PANEL - PANEL
	px, py = np.meshgrid(t + W / 2, t + H / 2)
	panel_img = _image("panel", np.asarray(panel(px, py), dtype=np.float32))
	me = bpy.data.meshes.new("panel")
	size = PANEL * U
	corners = [(-size, -size), (size, -size), (size, size), (-size, size)]
	me.from_pydata([(x, y, 9) for x, y in corners], [], [(0, 3, 2, 1)])
	uv = me.uv_layers.new(name="uv")
	for loop, uv_loop in zip(me.loops, uv.data):
		x, y = corners[loop.vertex_index]
		uv_loop.uv = ((x + size) / (2 * size), (y + size) / (2 * size))
	ob = bpy.data.objects.new("panel", me)
	scene.collection.objects.link(ob)
	ob.visible_camera = False
	mat = bpy.data.materials.new("panel")
	mat.use_nodes = True
	nt = mat.node_tree
	nt.nodes.clear()
	out = nt.nodes.new("ShaderNodeOutputMaterial")
	em = nt.nodes.new("ShaderNodeEmission")
	tex = nt.nodes.new("ShaderNodeTexImage")
	tex.image = panel_img
	tex.extension = "EXTEND"
	nt.links.new(tex.outputs[0], em.inputs["Color"])
	nt.links.new(em.outputs[0], out.inputs["Surface"])
	me.materials.append(mat)

	# (Far enough off that its light barely falls away across the card.)
	light = bpy.data.lights.new("key", "AREA")
	light.shape = "DISK"
	light.size = 12
	light.energy = 2800 * key
	lo = bpy.data.objects.new("key", light)
	lo.location = (-8.0, 8.8, 10.4)
	from mathutils import Vector

	lo.rotation_euler = (-Vector(lo.location)).to_track_quat("-Z", "Y").to_euler()
	scene.collection.objects.link(lo)
	lo.visible_glossy = False

	world = bpy.data.worlds.new("world")
	world.use_nodes = True
	bg = world.node_tree.nodes["Background"]
	bg.inputs[0].default_value = (ambient, ambient, ambient * 1.04, 1)
	bg.inputs[1].default_value = 1.0
	scene.world = world


def _scene(samples, cw, ch):
	bpy.ops.wm.read_factory_settings(use_empty=True)
	scene = bpy.context.scene
	scene.render.engine = "CYCLES"
	scene.cycles.device = "CPU"
	scene.cycles.samples = samples
	scene.cycles.use_denoising = True
	scene.cycles.max_bounces = 3
	scene.cycles.caustics_reflective = False
	scene.cycles.caustics_refractive = False
	scene.render.resolution_x = round(cw * RES)
	scene.render.resolution_y = round(ch * RES)
	scene.render.resolution_percentage = 100
	scene.render.film_transparent = True
	scene.cycles.pixel_filter_type = "BLACKMAN_HARRIS"
	scene.cycles.filter_width = 1.5
	scene.view_settings.view_transform = "Standard"
	scene.render.image_settings.file_format = "OPEN_EXR"
	scene.render.image_settings.color_mode = "RGBA"
	scene.render.image_settings.color_depth = "32"
	return scene


def _material(face, mode):
	"""`art`: the real materials, held out where the game draws. `diffuse`:
	white clay, for the shading. `gloss`: black and shiny, for the highlights."""
	c = face.c
	mat = bpy.data.materials.new(mode)
	mat.use_nodes = True
	nt = mat.node_tree
	nt.nodes.clear()
	new, link = nt.nodes.new, nt.links.new
	out = new("ShaderNodeOutputMaterial")
	uv = new("ShaderNodeUVMap")
	uv.uv_map = "card"

	def tex(name, array):
		node = new("ShaderNodeTexImage")
		node.image = _image(name, array)
		node.extension = "EXTEND"
		node.interpolation = "Cubic"
		link(uv.outputs[0], node.inputs["Vector"])
		return node

	finish = tex("finish", np.stack([face.rough, face.metal, face.coat], axis=-1))
	extra = tex("extra", np.stack([face.micro, face.aniso, face.fixed], axis=-1))
	split = new("ShaderNodeSeparateColor")
	link(finish.outputs[0], split.inputs[0])
	split2 = new("ShaderNodeSeparateColor")
	link(extra.outputs[0], split2.inputs[0])
	bump = new("ShaderNodeBump")
	bump.inputs["Strength"].default_value = 1.0
	bump.inputs["Distance"].default_value = U
	link(split2.outputs[0], bump.inputs["Height"])

	bsdf = new("ShaderNodeBsdfPrincipled")
	link(bump.outputs[0], bsdf.inputs["Normal"])
	link(bump.outputs[0], bsdf.inputs["Coat Normal"])
	link(split.outputs[0], bsdf.inputs["Roughness"])
	bsdf.inputs["Coat Roughness"].default_value = 0.035
	link(split.outputs[2], bsdf.inputs["Coat Weight"])
	if mode == "art":
		color = tex("color", face.color)
		link(color.outputs[0], bsdf.inputs["Base Color"])
		link(split.outputs[1], bsdf.inputs["Metallic"])
		link(split2.outputs[1], bsdf.inputs["Anisotropic"])
		tangent = new("ShaderNodeTangent")
		tangent.direction_type = "UV_MAP"
		tangent.uv_map = "card"
		link(tangent.outputs[0], bsdf.inputs["Tangent"])
		hold = new("ShaderNodeHoldout")
		mix = new("ShaderNodeMixShader")
		link(split2.outputs[2], mix.inputs[0])
		link(hold.outputs[0], mix.inputs[1])
		link(bsdf.outputs[0], mix.inputs[2])
		link(mix.outputs[0], out.inputs["Surface"])
	elif mode == "diffuse":
		bsdf.inputs["Base Color"].default_value = (0.8, 0.8, 0.8, 1)
		bsdf.inputs["Specular IOR Level"].default_value = 0
		bsdf.inputs["Coat Weight"].default_value = 0
		nt.links.remove(bsdf.inputs["Coat Weight"].links[0])
		bsdf.inputs["Roughness"].default_value = 1
		nt.links.remove(bsdf.inputs["Roughness"].links[0])
		link(bsdf.outputs[0], out.inputs["Surface"])
	else:
		bsdf.inputs["Base Color"].default_value = (0, 0, 0, 1)
		link(bsdf.outputs[0], out.inputs["Surface"])
	return mat


def _read(path):
	img = bpy.data.images.load(path)
	w, h = img.size
	buf = np.empty(w * h * 4, dtype=np.float32)
	img.pixels.foreach_get(buf)
	bpy.data.images.remove(img)
	return buf.reshape(h, w, 4)[::-1].copy()


def render_face(face, work, name, samples=None, studio=None, modes=("art", "diffuse", "gloss")):
	"""Render a painted face; returns {mode: linear RGBA array}."""
	c = face.c
	scene = _scene(samples or (40 if DRAFT else 128), c.W, c.H)
	_studio(scene, c.W, c.H, **(studio or {}))
	# The relief's corners, one per render pixel.
	corners = np.asarray(
		Image.fromarray(face.height, mode="F").resize(
			(round(c.W * RES) + 1, round(c.H * RES) + 1), Image.BILINEAR
		),
		dtype=np.float32,
	)
	ob = _relief_mesh("card", corners, c.W, c.H)
	out = {}
	for mode in modes:
		ob.data.materials.clear()
		ob.data.materials.append(_material(face, mode))
		path = os.path.join(work, f"{name}-{mode}.exr")
		if not (REUSE and os.path.exists(path)):
			scene.render.filepath = path
			bpy.ops.render.render(write_still=True)
		out[mode] = _read(path)
	return out


# ------------------------------------------------------------------ output --


def art_image(rgba):
	"""The art render as a straight-alpha 8-bit picture."""
	a = np.clip(rgba[..., 3:4], 0, 1)
	rgb = np.where(a > 1e-4, rgba[..., :3] / np.maximum(a, 1e-4), 0)
	out = np.concatenate([linear_to_srgb(rgb), a], axis=-1)
	return (np.clip(out, 0, 1) * 255 + 0.5).astype(np.uint8)


def light_image(
	diffuse, gloss, face, shade=1.0, shine=1.0, lift=0.6, under=0.05, even=0.0
):
	"""The shading and the gloss as one black-to-white picture with alpha: laid
	over a color it darkens it where the card is in shade and whitens it where
	it catches the light (by as much as that light lifts a dark color, `under`).
	Nothing over the parts that are art already, unless the face says so."""
	lum = lambda a: a[..., 0] * 0.2126 + a[..., 1] * 0.7152 + a[..., 2] * 0.0722
	fixed = to_render_size(face.fixed)
	where_shade = 1 - fixed if face.shade is None else to_render_size(face.shade)
	where_glint = 1 - fixed if face.glint is None else to_render_size(face.glint)
	d = lum(diffuse)
	free = where_shade > 0.5
	if even:
		# A tile: only the grain, the light's own slope across it taken out.
		rel = d / blur(d, even) * to_render_size(face.tone)
	else:
		ref = np.percentile(d[free], 65) if free.any() else d.max()
		rel = d / ref * to_render_size(face.tone)
	dark = np.clip((1 - rel) * shade, 0, 0.9) * where_shade
	up = np.clip((rel - 1) * lift, 0, 0.6) * where_shade
	# Only the gloss that stands out: a flat card's even sheen says nothing.
	g = lum(gloss)
	glossy = where_glint > 0.5
	if even:
		g = np.clip(g - blur(g, even), 0, None)
	else:
		g = np.clip(g - (np.percentile(g[glossy], 12) if glossy.any() else 0), 0, None)
	base = linear_to_srgb(np.float32(under))
	s = (linear_to_srgb(under + g * shine) - base) / (1 - base)
	s = np.clip(s, 0, 0.95) * where_glint
	white = 1 - (1 - up) * (1 - s)
	alpha = 1 - (1 - dark) * (1 - white)
	grey = np.where(alpha > 1e-4, white / np.maximum(alpha, 1e-4), 0)
	if not even:
		grey, alpha = calm(grey), calm(alpha)
	out = np.stack([grey, grey, grey, alpha], axis=-1)
	return (np.clip(out, 0, 1) * 255 + 0.5).astype(np.uint8)


# A print is saved this many times as dark as it is laid (the design draws it
# at this opacity), so its faint lines keep their steps of strength.
PRINT_OPACITY = 0.35


def print_image(pressed, plain, shade=1.0, shine=1.0, under=0.05):
	"""What a pattern pressed into a face takes from that face's light, as a
	picture of its own: black, as dense as its lines are in shade or lose the
	gloss. It is laid under the player; the face's own light, which goes over
	him, has no lines in it then. `pressed` and `plain` are the same face
	rendered with the pattern and without."""
	lum = lambda a: a[..., 0] * 0.2126 + a[..., 1] * 0.7152 + a[..., 2] * 0.0722
	rel = lum(pressed["diffuse"]) / np.maximum(lum(plain["diffuse"]), 1e-4)
	dark = np.clip((1 - rel) * shade, 0, 0.9)
	# The gloss the same way light_image lays it, with and without.
	g0, g1 = lum(plain["gloss"]), lum(pressed["gloss"])
	floor = np.percentile(g0, 12)
	base = linear_to_srgb(np.float32(under))
	laid = lambda g: np.clip(
		(linear_to_srgb(under + np.clip(g - floor, 0, None) * shine) - base) / (1 - base),
		0,
		0.95,
	)
	s0, s1 = laid(g0), laid(g1)
	less = np.clip(1.2 * (s0 - s1) / (1 - s0), 0, 0.9)
	dark = 1 - (1 - dark) * (1 - less)
	# (Two renders never match to the last grain: what is that faint is no line.)
	dark = np.clip((dark - 0.02) / (1 - 0.02), 0, 1)
	alpha = np.clip(dark / PRINT_OPACITY, 0, 1)
	out = np.stack([0 * alpha, 0 * alpha, 0 * alpha, alpha], axis=-1)
	return (out * 255 + 0.5).astype(np.uint8)


def calm(a, radius=0.63, keep=0.02):
	"""The render's last grain taken out of the smooth stretches, every edge
	left as it is. A picture's alpha is saved exactly (saved coarser, a slow
	slope of light breaks into steps), and grain is what makes that big."""
	soft = blur(a, radius * RES)
	edge = np.clip((np.abs(a - soft) - keep) / keep, 0, 1)
	return soft * (1 - edge) + a * edge


def foil_image(rgba, floor=0.3, gain=1.0, dark=0.15, wash=None, wash_alpha=0.0):
	"""A foil render as a picture laid over the card's printing, the way ink
	sits on foil board: where the foil catches the light its color comes
	through, where it mirrors a dark room the printing dulls a little, and a
	colored version washes everything with its color."""
	t = linear_to_srgb(np.clip(rgba[..., :3], 0, 4))
	lum = t[..., 0] * 0.2126 + t[..., 1] * 0.7152 + t[..., 2] * 0.0722
	hi = np.clip((t - floor) / (1 - floor), 0, 1) * gain
	a_h = np.clip(hi.max(axis=-1), 0, 0.97)
	col_h = hi / np.maximum(hi.max(axis=-1, keepdims=True), 1e-4)
	a_d = dark * np.clip(1 - lum / floor, 0, 1)
	w = wash_alpha if wash is not None else 0.0
	col_w = linear_to_srgb(hex_linear(wash)) if wash is not None else np.zeros(3)
	alpha = 1 - (1 - a_d) * (1 - w) * (1 - a_h)
	pre = col_w[None, None, :] * (w * (1 - a_h))[..., None] + col_h * a_h[..., None]
	rgb = pre / np.maximum(alpha, 1e-4)[..., None]
	# Where next to nothing shows, the color is only noise: take the color
	# around it instead (smaller files, nothing seen).
	near = blur(pre, 6) / np.maximum(blur(alpha, 6), 1e-4)[..., None]
	sure = np.clip(alpha / 0.12, 0, 1)[..., None]
	rgb = rgb * sure + near * (1 - sure)
	out = np.concatenate([rgb, alpha[..., None]], axis=-1)
	return (np.clip(out, 0, 1) * 255 + 0.5).astype(np.uint8)


def to_render_size(a):
	"""A painted map brought down to the render's size."""
	img = Image.fromarray(np.asarray(a, dtype=np.float32), mode="F")
	size = (round(a.shape[1] / SUPER), round(a.shape[0] / SUPER))
	return np.asarray(img.resize(size, Image.BOX), dtype=np.float32)


def save(rgba8, path, quality=84, alpha_quality=90, small=True, width=None):
	"""Write a picture as WebP (`width` wide if given), and a half-size copy
	beside it for small cards."""
	img = Image.fromarray(rgba8, mode="RGBA")
	if width and img.width != width:
		img = img.resize((width, round(img.height * width / img.width)), Image.LANCZOS)
	os.makedirs(os.path.dirname(path), exist_ok=True)
	if rgba8[..., 3].min() == 255:
		img = img.convert("RGB")
	options = dict(quality=quality, alpha_quality=alpha_quality, method=6)
	img.save(path, "WEBP", **options)
	if small:
		half = img.resize((img.width // 2, img.height // 2), Image.LANCZOS)
		half.save(path.replace(".webp", "-s.webp"), "WEBP", **options)
