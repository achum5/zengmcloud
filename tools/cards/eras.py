# The faces of the designs added for the seasons before 2019
# (src/common/cardTemplateEras.ts), painted for relief.py the way designs.py
# paints the first four. Sizes are in card units and match the pieces there.
#
# Nothing on a card crosses the player (src/common/cardHead.ts): what is
# pressed into a face where he stands goes in a picture of its own (PRINTS),
# drawn before him. The light laid over him is only a smooth gloss there.
import math

import numpy as np

from designs import brushed, card_edge, groove
from modern import bead, plain_back
from relief import (
	Face,
	H,
	W,
	cover,
	default_panel,
	hex_linear,
	noise,
	raised,
	sd_circle,
	sd_poly,
	sd_rrect,
	smooth,
)


class Turned:
	"""The card's spots as a box turned `deg` about its middle has them (a
	piece's `rotate`): a shape measured in it comes out turned with the box."""

	def __init__(self, c, x, y, w, h, deg):
		t = math.radians(deg)
		cx, cy = x + w / 2, y + h / 2
		dx, dy = c.x - cx, c.y - cy
		self.x = cx + dx * math.cos(t) + dy * math.sin(t)
		self.y = cy - dx * math.sin(t) + dy * math.cos(t)


def clipped(x, y, w, h, *shares):
	"""A box's clip polygon, its points given as shares of the box."""
	return [(x + w * sx, y + h * sy) for sx, sy in shares]


def zigzag(x, y, w, h, teeth, thick):
	"""The game's zigzag in a box: `teeth` teeth, as thick as `thick` of it."""
	top, bottom = [], []
	for i in range(teeth * 2 + 1):
		px = x + w * i / (teeth * 2)
		up = i % 2 == 1
		top.append((px, y + (0 if up else h * (1 - thick))))
		bottom.insert(0, (px, y + (h * thick if up else h)))
	return top + bottom


# ------------------------------------------------------------------ Album --

ALBUM_PRINT = (20, 16, 210, 258, 1.5)
ALBUM_PHOTO = (28, 24, 194, 242)
ALBUM_MOUNTS = [
	[(18.5, 14.5), (36.5, 14.5), (18.5, 32.5)],
	[(213.5, 14.5), (231.5, 14.5), (231.5, 32.5)],
	[(18.5, 257.5), (36.5, 275.5), (18.5, 275.5)],
	[(231.5, 257.5), (231.5, 275.5), (213.5, 275.5)],
]
# The label tapes: (the box, how far it is turned).
ALBUM_TAPES = [((20, 284, 210, 20), -1.2), ((20, 309, 176, 14), 0.9)]


def album_front(c):
	"""A page of rough album paper; a glossy print lying on it, held by four
	paper corners; two strips of label tape, each a little crowned."""
	face = Face(c)
	face.rough[...] = 0.95
	face.coat[...] = 0.0
	card_edge(face, 8, drop=0.5, width=1.1)
	sheet = sd_rrect(c, *ALBUM_PRINT)
	face.paint(cover(c, sheet), rough=0.34, coat=0.6)
	face.height += raised(sheet, 0.4, 0.5)
	face.paint(cover(c, sd_rrect(c, *ALBUM_PHOTO)), rough=0.22, coat=0.9)
	for points in ALBUM_MOUNTS:
		mount = sd_poly(c, points)
		face.paint(cover(c, mount), rough=0.62, coat=0.08)
		face.height += raised(mount, 0.5, 0.45)
		# (A line pressed inside its edge, as a bought corner has.)
		groove(face, mount + 2.2, 0.3, 0.14)
	for (x, y, w, h), deg in ALBUM_TAPES:
		t = Turned(c, x, y, w, h, deg)
		strip = sd_rrect(t, x, y, w, h, 0.5)
		on = cover(c, strip)
		face.paint(on, rough=0.24, coat=0.85, micro=0.0)
		across = np.clip((t.y - (y + h / 2)) / (h / 2), -1, 1)
		face.height += raised(strip, 0.45, 0.45) + 0.3 * (1 - across**2) * on
	return face


# -------------------------------------------------------------- Newsprint --

NEWSPRINT_PHOTO = (16, 36, 218, 214)
NEWSPRINT_RULES = (28.7, 30.85, 306.3, 335.8)


def newsprint_sheet(c, seed, cockle=6.0):
	"""Thin uncoated paper: it never lies quite flat, and it has yellowed
	toward its edges."""
	face = Face(c)
	face.rough[...] = 0.97
	face.coat[...] = 0.0
	edge = card_edge(face, 6, drop=0.4, width=1.0)
	face.height += cockle * (noise(c, 90, seed, octaves=2) - 0.5)
	toned = smooth((edge + 20) / 20) * (0.5 + noise(c, 16, seed + 1, octaves=2))
	face.tone *= 1 - 0.1 * toned
	face.tone *= 1 + 0.05 * (noise(c, 34, seed + 2, octaves=2) - 0.5)
	return face


def newsprint_front(c):
	"""The sheet; the rules and the photograph's plate pressed in a hair, as
	letterpress leaves them, and the photograph's heavier ink a touch
	smoother."""
	face = newsprint_sheet(c, 61)
	photo = sd_rrect(c, *NEWSPRINT_PHOTO)
	face.paint(cover(c, photo), rough=0.8)
	groove(face, photo, 0.45, 0.1)
	column = cover(c, np.abs(c.x - 125) - 109)
	for y in NEWSPRINT_RULES:
		face.micro -= 0.09 * np.exp(-(((c.y - y) / 0.5) ** 2)) * column
	return face


def newsprint_back(c):
	return newsprint_sheet(c, 71)


# ----------------------------------------------------------------- Zigzag --

ZIGZAG_TILT = -4
ZIGZAG_SLAB = (-6, 279, 230, 38)


def zigzag_front(c, shapes=False):
	"""A card at full gloss, the name's slab standing off it. `shapes`: with
	the shapes behind him pressed up out of the card, the two big ones
	scored with fine lines (PRINTS: they go under the player)."""
	face = Face(c)
	face.rough[...] = 0.22
	face.coat[...] = 0.9
	card_edge(face, 10)
	x, y, w, h = ZIGZAG_SLAB
	t = Turned(c, x, y, w, h, ZIGZAG_TILT)
	slab = sd_poly(t, clipped(x, y, w, h, (0, 0), (1, 0), (0.94, 1), (0, 1)))
	face.height += raised(slab, 0.65, 0.6)
	if shapes:
		up = np.zeros((c.h, c.w), dtype=np.float32)

		def press(sd, height=0.4):
			nonlocal up
			up = np.maximum(up, raised(sd, height, 0.55))

		circle = sd_circle(c, 39, 49, 85)
		press(circle)
		triangle = sd_poly(c, clipped(150, 96, 130, 124, (1, 0), (1, 1), (0, 0.62)))
		press(triangle)
		t = Turned(c, -10, 198, 270, 30, -9)
		press(sd_poly(t, zigzag(-10, 198, 270, 30, 10, 0.62)), 0.5)
		t = Turned(c, 6, 236, 74, 13, 12)
		press(sd_poly(t, zigzag(6, 236, 74, 13, 5, 0.4)))
		for (x, y, w, h), deg in (((20, 150, 16, 14), 20), ((216, 236, 15, 13), -18)):
			t = Turned(c, x, y, w, h, deg)
			press(sd_poly(t, clipped(x, y, w, h, (0.5, 0), (1, 1), (0, 1))), 0.35)
		face.height += up
		# Rings scored into the circle, lines into the triangle along its
		# long side.
		far = np.hypot(c.x - 39, c.y - 49)
		ring = np.clip(1 - np.abs(((far / 7.0) % 1.0) - 0.5) * 7.0 / 0.45, 0, 1)
		face.micro -= 0.14 * ring * cover(c, circle + 2.5)
		a = math.atan2(172.88 - 96, 150 - 280)
		u = (c.x - 280) * -math.sin(a) + (c.y - 96) * math.cos(a)
		line = np.clip(1 - np.abs(((u / 5.0) % 1.0) - 0.5) * 5.0 / 0.45, 0, 1)
		face.micro -= 0.14 * line * cover(c, triangle + 2.5)
	return face


# ----------------------------------------------------------------- Marble --

MARBLE_FRAME = (12, 12, 226, 266, 2)
MARBLE_WINDOW = (14.5, 14.5, 221, 261)
MARBLE_PLAQUE = (26, 288, 198, 32, 2)
# The line of lettering under the plaque, and the plate a numbered card's
# number is on at the end of it.
MARBLE_LINE = (22, 323, 206, 16, 2)
MARBLE_NUMBER = (180, 324.5, 44, 13, 1)


def stone(c, seed):
	"""Polished stone: how much lighter or darker than its color each spot
	is (slow clouds, a darker edge beside a vein), and how much of a vein is
	there - pale veins that cross it on a slant, wander, thicken, thin and
	give out, finer ones branching off another way."""
	swirl = noise(c, 95, seed, octaves=2) - 0.5
	shake = noise(c, 9, seed + 1, octaves=2) - 0.5

	def veins(angle, apart, wander, width, seed):
		t = math.radians(angle)
		phase = (c.x * math.cos(t) + c.y * math.sin(t)) / apart
		phase += wander * swirl + 0.07 * shake
		off = np.abs(phase - np.round(phase))
		wide = width * (0.35 + 1.9 * noise(c, 30, seed, octaves=2) ** 2)
		there = smooth((noise(c, 52, seed + 1, octaves=2) - 0.34) / 0.2)
		return np.exp(-((off / wide) ** 2)) * there, np.exp(-((off / (wide * 7)) ** 2)) * there

	main, stain = veins(64, 62, 1.7, 0.02, seed + 2)
	branch, _ = veins(-24, 41, 1.3, 0.014, seed + 4)
	cloud = noise(c, 85, seed + 6, octaves=4, gain=0.6)
	tone = 1 + 0.46 * (cloud - 0.5) - 0.12 * stain
	return tone, np.maximum(main, 0.45 * branch)


def marble_front(c):
	"""Polished stone; the portrait's window let into it behind a frame's
	bead; a plaque standing off it, a line cut inside its edge."""
	face = Face(c)
	face.rough[...] = 0.1
	face.coat[...] = 1.0
	card_edge(face, 9)
	frame = sd_rrect(c, *MARBLE_FRAME)
	window = sd_rrect(c, *MARBLE_WINDOW)
	plaque = sd_rrect(c, *MARBLE_PLAQUE)
	on_stone = (1 - cover(c, frame)) * (1 - cover(c, plaque))
	tone, vein = stone(c, 81)
	# The veins thin out under the lettering, and none crosses the number's
	# plate (the light is laid over both).
	vein *= 0.4 + 0.6 * smooth(sd_rrect(c, *MARBLE_LINE) / 7)
	vein *= smooth((sd_rrect(c, *MARBLE_NUMBER) - 1) / 6)
	face.tone = 1 + (tone + 0.85 * vein - 1) * on_stone
	face.paint(cover(c, frame), rough=0.3, coat=0.6)
	face.height += bead(frame, 2.5, 0.8) * (window > 0)
	face.paint(cover(c, window), rough=0.24, coat=0.85)
	face.height -= 0.45 * smooth(-window / 1.0)
	on = cover(c, plaque)
	face.paint(on, rough=0.42, coat=0.35)
	face.height += raised(plaque, 0.9, 0.9)
	groove(face, plaque + 2.0, 0.3, 0.16)
	return face


def marble_back(c):
	"""Coated cream stock, two hairlines pressed round it."""
	face = Face(c)
	face.rough[...] = 0.55
	face.coat[...] = 0.2
	card_edge(face, 9)
	groove(face, sd_rrect(c, 6, 6, 238, 338, 5), 0.4, 0.14)
	groove(face, sd_rrect(c, 8.2, 8.2, 233.6, 333.6, 3.5), 0.25, 0.1)
	return face


# ----------------------------------------------------------------- Carbon --

CARBON_BEZEL = (10, 10, 230, 256, 8)
CARBON_WINDOW = (17, 17, 216, 242, 3)
CARBON_PLATE = (10, 277, 230, 42, 4)
# The screws: (where, how far its slot is turned), on the bezel and on the
# plate.
CARBON_SCREWS = [
	((15.4, 15.4), 0.5),
	((234.6, 15.4), 2.1),
	((15.4, 260.6), 1.2),
	((234.6, 260.6), 2.8),
	((16.5, 298.0), 0.2),
	((233.5, 298.0), 1.7),
]
CARBON_STANDS = 0.9  # how far the bezel and the plate stand off the weave
ALUMINUM = hex_linear("#e2e6e9")
STEEL = hex_linear("#aeb5bb")


def carbon_tile(c):
	"""A patch of woven carbon that meets itself at its edges: a twill, each
	tow going over two and under two, rounded across and bowed along the
	stretch that shows."""
	face = Face(c)
	face.rough[...] = 0.4
	face.coat[...] = 0.0
	tow = c.W / (16 * math.sqrt(2))
	u = (c.x + c.y) / (math.sqrt(2) * tow)
	v = (c.x - c.y) / (math.sqrt(2) * tow)
	i, j = np.floor(u), np.floor(v)
	fu, fv = u - i, v - j
	turn = (i + j) % 4
	warp = turn < 2
	round_ = lambda f: np.sqrt(np.clip(1 - (2 * f - 1) ** 2, 0, 1))
	along = np.where(warp, (turn + fu) / 2, (turn - 2 + fv) / 2)
	bowed = np.sin(math.pi * np.clip(along, 0, 1)) ** 0.6
	face.micro += 0.34 * (np.where(warp, round_(fv), round_(fu)) * bowed - 0.5)
	# The two ways the fiber runs never catch the light alike.
	face.tone *= np.where(warp, 1.08, 0.94)
	return face


def carbon_panel(x, y):
	"""The usual light, and a soft lamp over the name's plate: brushed metal
	shows where the light is."""
	lamp = 2.4 * np.exp(-(((x - 96) / 120) ** 2 + ((y - 300) / 70) ** 2))
	return default_panel(x, y) + lamp


def carbon_front(c):
	"""Lacquer over the weave; a machined bezel standing off it round the
	window; a brushed plate under it, held by two screws, four more in the
	bezel's corners. The plate and the screws are the art."""
	face = Face(c)
	face.rough[...] = 0.16
	face.coat[...] = 1.0
	card_edge(face, 10)
	bezel = sd_rrect(c, *CARBON_BEZEL)
	window = sd_rrect(c, *CARBON_WINDOW)
	ring = np.maximum(bezel, -window)
	face.paint(cover(c, ring), rough=0.34, coat=0.25)
	face.height += raised(ring, CARBON_STANDS, 1.1)
	face.paint(cover(c, window), rough=0.22, coat=0.9)
	plate = sd_rrect(c, *CARBON_PLATE)
	on = cover(c, plate)
	face.paint(
		on, color=ALUMINUM, metal=1.0, rough=0.3, coat=0.0, aniso=0.75, micro=0.0, fixed=1.0
	)
	face.height += raised(plate, CARBON_STANDS, 0.8)
	face.micro += 0.035 * brushed(c, seed=5) * on
	groove(face, plate + 1.8, 0.3, 0.2)
	for (x, y), turn in CARBON_SCREWS:
		r = 2.6
		far = np.hypot(c.x - x, c.y - y)
		on = cover(c, far - r)
		face.paint(
			on, color=STEEL, metal=1.0, rough=0.2, coat=0.0, aniso=0.0, micro=0.0, fixed=1.0
		)
		dome = 0.6 * np.sqrt(np.clip(1 - (far / r) ** 2, 0, 1))
		off = np.abs((c.x - x) * math.sin(turn) - (c.y - y) * math.cos(turn))
		slot = 0.55 * np.exp(-((off / 0.42) ** 2)) * (far < r - 0.5)
		face.height = face.height * (1 - on) + (CARBON_STANDS + dome - slot) * on
	return face


# ------------------------------------------------------------------ Facet --

FACET_LABEL = (12, 284, 226, 54, 3)
FACET_DIAMOND = (191, 297, 30, 30, 3)


def facets(c, size=36.0, depth=14.0, lean=0.13, seed=9):
	"""The card cut into flat triangles, each tilted its own way, the whole
	of it leaning away from the light (so nearly every one is in some
	shade, and none is lost)."""
	rng = np.random.default_rng(seed)
	nx, ny = int(W / size) + 4, int(H / size) + 4
	gx = (np.arange(nx)[None, :] - 1.5) * size + (rng.random((ny, nx)) - 0.5) * size * 0.72
	gy = (np.arange(ny)[:, None] - 1.5) * size + (rng.random((ny, nx)) - 0.5) * size * 0.72
	gz = rng.random((ny, nx)) * depth - lean * (gx + gy)
	out = np.zeros((c.h, c.w), dtype=np.float32)
	area = lambda a, b, d: (b[0] - a[0]) * (d[1] - a[1]) - (d[0] - a[0]) * (b[1] - a[1])
	for j in range(ny - 1):
		for i in range(nx - 1):
			q = [(j, i), (j, i + 1), (j + 1, i + 1), (j + 1, i)]
			p = [(float(gx[k]), float(gy[k]), float(gz[k])) for k in q]
			split = [(0, 1, 2), (0, 2, 3)] if rng.random() < 0.5 else [(0, 1, 3), (1, 2, 3)]
			if any(area(p[a], p[b], p[d]) <= 0 for a, b, d in split):
				split = [(0, 1, 3), (1, 2, 3)] if split[0] == (0, 1, 2) else [(0, 1, 2), (0, 2, 3)]
			for a, b, d in split:
				pa, pb, pd = p[a], p[b], p[d]
				x0 = max(0, int(math.floor(min(pa[0], pb[0], pd[0]) * c.res)))
				x1 = min(c.w, int(math.ceil(max(pa[0], pb[0], pd[0]) * c.res)) + 1)
				y0 = max(0, int(math.floor(min(pa[1], pb[1], pd[1]) * c.res)))
				y1 = min(c.h, int(math.ceil(max(pa[1], pb[1], pd[1]) * c.res)) + 1)
				if x0 >= x1 or y0 >= y1:
					continue
				sx, sy = c.x[y0:y1, x0:x1], c.y[y0:y1, x0:x1]
				whole = area(pa, pb, pd)
				wb = ((sx - pa[0]) * (pd[1] - pa[1]) - (pd[0] - pa[0]) * (sy - pa[1])) / whole
				wd = ((pb[0] - pa[0]) * (sy - pa[1]) - (sx - pa[0]) * (pb[1] - pa[1])) / whole
				wa = 1 - wb - wd
				inside = (wa >= -1e-4) & (wb >= -1e-4) & (wd >= -1e-4)
				z = wa * pa[2] + wb * pb[2] + wd * pd[2]
				out[y0:y1, x0:x1] = np.where(inside, z, out[y0:y1, x0:x1])
	return out


def facet_front(c, cut=False):
	"""A card at full gloss, the name's label standing off it, matte, the
	number's diamond glossed on that. `cut`: the card cut into facets and no
	label (PRINTS: the facets go under the player, and the label covers
	what is under it)."""
	face = Face(c)
	face.rough[...] = 0.2
	face.coat[...] = 0.9
	if cut:
		face.height += facets(c)
		return face
	card_edge(face, 10)
	label = sd_rrect(c, *FACET_LABEL)
	face.paint(cover(c, label), rough=0.6, coat=0.1)
	face.height += raised(label, 0.8, 0.7)
	x, y, w, h, r = FACET_DIAMOND
	diamond = sd_rrect(Turned(c, x, y, w, h, 45), x, y, w, h, r)
	face.paint(cover(c, diamond), rough=0.22, coat=0.9)
	face.height += raised(diamond, 0.3, 0.5)
	return face


def facet_plain(c):
	"""The face the facets are measured against: flat, no label either."""
	face = Face(c)
	face.rough[...] = 0.2
	face.coat[...] = 0.9
	return face


# name: (the painting, {"studio": the light, "light": how the light is laid,
# "print": what its print is laid with instead})
FACES = {
	"album/front": (album_front, {"light": dict(shade=1.0, shine=0.8, lift=0.8)}),
	"album/back": (
		plain_back(0.97, 0.0, radius=8),
		{"light": dict(shade=1.2, shine=0.4, lift=0.8)},
	),
	"newsprint/front": (newsprint_front, {"light": dict(shade=1.15, shine=0.3, lift=0.8)}),
	"newsprint/back": (newsprint_back, {"light": dict(shade=1.15, shine=0.3, lift=0.8)}),
	"zigzag/front": (zigzag_front, {"light": dict(shade=0.75, shine=1.0)}),
	"zigzag/back": (plain_back(0.5, 0.25, band=52), {"light": dict(shade=0.8, shine=0.6)}),
	"marble/front": (marble_front, {"light": dict(shade=0.8, shine=1.0, lift=0.8)}),
	"marble/back": (marble_back, {"light": dict(shade=0.9, shine=0.5)}),
	"carbon/front": (
		carbon_front,
		{"studio": dict(panel=carbon_panel), "light": dict(shade=0.8, shine=0.9)},
	),
	"carbon/back": (
		plain_back(0.3, 0.7),
		{"light": dict(shade=0.8, shine=0.4, lift=0.35)},
	),
	"facet/front": (
		facet_front,
		{"light": dict(shade=0.75, shine=1.0), "print": dict(shade=1.5)},
	),
	"facet/back": (plain_back(0.45, 0.35), {"light": dict(shade=0.8, shine=0.6)}),
}

# What is pressed into a face behind the player (see designs.PRINTS). A
# pair is (the face with it, the face it is measured against), when that is
# not the face's own painting.
PRINTS = {
	"zigzag/front": lambda c: zigzag_front(c, shapes=True),
	"facet/front": (lambda c: facet_front(c, cut=True), facet_plain),
}

# Fine textures that repeat (see designs.TILES).
TILES = {
	"carbon": (carbon_tile, 50, dict(shade=1.0, shine=1.0, lift=1.5)),
}
