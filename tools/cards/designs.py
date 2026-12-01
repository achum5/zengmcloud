# The four designs' faces, painted for relief.py. Sizes are in card units and
# match the pieces in src/common/cardTemplateDefaults.ts: what is painted
# `fixed` here is drawn there as an image, the rest is colored by the game.
#
# Nothing on a card crosses the player (src/common/cardHead.ts): a pattern
# pressed into a face goes in its art or in a picture of its own (PRINTS),
# both drawn before him. The light laid over him is only a smooth gloss there.
import numpy as np

import math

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


def card_edge(face, radius, drop=0.4, width=0.9):
	"""The cut edge: the face falls away a little at the card's outline."""
	c = face.c
	sd = sd_rrect(c, 0, 0, W, H, radius)
	face.height -= drop * (1 - smooth(-sd / width))
	return sd


def groove(face, sd, width=0.5, depth=0.25):
	"""A fine pressed line along a shape's outline."""
	face.micro -= depth * np.exp(-((sd / width) ** 2))


def maple(c, x, y, w, h, plank=11.0, seed=7):
	"""A maple floor seen from above: strips along the width, end joints
	staggered. Returns (linear color, fine relief)."""
	rng = np.random.default_rng(seed)
	row = np.floor((c.y - y) / plank).astype(np.int32)
	rows = int(np.ceil(h / plank)) + 1
	color = np.zeros((c.h, c.w, 3), dtype=np.float32)
	micro = np.zeros((c.h, c.w), dtype=np.float32)
	light = hex_linear("#eec486")
	dark = hex_linear("#cf9550")
	line = hex_linear("#a2682c")
	# Grain: long fine lines along the board, a slower figure across it.
	fine = noise(c, 0.8, seed, octaves=2, stretch=(60, 1))
	figure = noise(c, 4.5, seed + 1, octaves=2, stretch=(10, 1))
	pores = noise(c, 0.3, seed + 2, stretch=(22, 1))
	for r in range(rows):
		m = row == r
		if not m.any():
			continue
		# Each board its own cut of the tree, and its own end joints.
		shift = rng.random()
		tone = 0.86 + 0.26 * rng.random()
		warm = rng.random()
		g = np.clip(0.6 * figure[m] + 0.4 * fine[m] + (shift - 0.5) * 0.3, 0, 1)
		g = smooth((g - 0.3) / 0.4)[:, None]
		col = light[None, :] * (1 - g) + dark[None, :] * g
		# The fine dark lines of the growth rings.
		ring = smooth((np.abs(fine[m] * 2 - 1) - 0.62) / 0.2)[:, None]
		pore = smooth((pores[m] - 0.68) / 0.15)[:, None]
		inked = np.clip(0.55 * ring + 0.35 * pore, 0, 0.8)
		col = col * (1 - inked) + line[None, :] * inked
		col = col * tone * (np.array([1.0, 0.975, 0.93]) ** (warm * 2))[None, :]
		color[m] = col
		micro[m] = -0.03 * inked[:, 0]
		joints = x + (np.sort(rng.random(3)) * 0.8 + 0.1 + (r % 2) * 0.05) * w
		for jx in joints[: 2 + (r % 2)]:
			d = np.abs(c.x - jx)
			cut = np.exp(-((d / 0.28) ** 2)) * m
			color *= 1 - 0.6 * cut[..., None]
			micro -= 0.22 * cut
	# The seams between strips.
	across = (c.y - y) / plank
	seam = np.abs(across - np.round(across)) * plank
	cut = np.exp(-((seam / 0.3) ** 2))
	color *= 1 - 0.62 * cut[..., None]
	micro -= 0.25 * cut
	return color, micro


def brushed(c, seed=3, along=40, across=0.22):
	"""Brush marks along the card's width, as a fine relief around zero."""
	return noise(c, across, seed, octaves=2, stretch=(along / across, 1)) - 0.5


GOLD = hex_linear("#f1c15a")


def stock(c, grain, flecks, seed, coarse=1.0):
	"""A patch of uncoated stock that meets itself at its edges: a fibrous
	surface, and flecks in the pulp."""
	face = Face(c)
	face.rough[...] = 0.95
	face.coat[...] = 0.0
	n = lambda cell, s, **kw: noise(c, cell * coarse, seed + s, wrap=True, **kw)
	fibre = n(0.7, 0, octaves=3) - 0.5
	lay = n(0.45, 1, stretch=(7, 1)) + n(0.45, 2, stretch=(1, 7)) - 1
	face.micro += grain * (fibre + 0.6 * lay)
	speck = smooth((n(0.55, 3) - 0.78) / 0.1)
	pale = smooth((n(0.7, 4) - 0.8) / 0.1)
	face.tone *= 1 - flecks * speck + 0.6 * flecks * pale
	return face


def paper_tile(c):
	"""Cream card stock."""
	return stock(c, grain=0.085, flecks=0.05, seed=100)


def board_tile(c):
	"""Raw grey board: coarser, more in it."""
	return stock(c, grain=0.12, flecks=0.12, seed=200, coarse=1.25)


def twill_tile(c):
	"""A fine twill pressed into soft-touch stock."""
	face = Face(c)
	face.rough[...] = 0.5
	face.coat[...] = 0.25
	u = (c.x + c.y) / c.W
	v = (c.x - c.y) / c.W
	weave = np.sin(2 * math.pi * 18 * u) * (0.6 + 0.4 * np.sin(2 * math.pi * 9 * v))
	face.micro += 0.035 * weave + 0.02 * (noise(c, 0.6, 300, octaves=2, wrap=True) - 0.5)
	return face


def hardwood_panel(x, y):
	"""The usual light, and a long lamp low over the floor: the polish on
	the boards and the nameplate shows as a streak across them."""
	t = math.radians(-7)
	across = (x - W / 2) * math.sin(t) + (y - H / 2) * math.cos(t)
	lamp = 1.6 * np.exp(-(((across - 131) / 4.5) ** 2))
	glow = 0.85 * np.exp(-(((x - 125) / 230) ** 2 + ((y - 318) / 75) ** 2))
	return default_panel(x, y) + lamp + glow


def hardwood_front(c):
	face = Face(c)
	face.rough[...] = 0.3
	face.coat[...] = 0.55
	card_edge(face, 10)
	# The printed panel: a hairline pressed around it.
	panel = sd_rrect(c, 7, 7, 236, 336, 4)
	groove(face, panel, 0.4, 0.1)

	# The floor.
	strip = np.maximum(panel, 288 - c.y)
	on = cover(c, strip)
	wood, grain = maple(c, 7, 288, 236, 55)
	face.paint(on, color=wood, rough=0.28, coat=0.6, fixed=1.0)
	face.micro += grain * on

	# A gold rule between the picture and the floor.
	rule = sd_rrect(c, 7, 284.6, 236, 3.4, 0)
	rule = np.maximum(rule, panel)
	on = cover(c, rule)
	face.paint(on, color=GOLD, metal=1.0, rough=0.2, coat=0.0, fixed=1.0)
	face.height += 0.55 * np.clip(1 - ((c.y - 286.3) / 1.7) ** 2, 0, 1) * on

	# The nameplate: a brushed gold plate standing off the floor.
	plate = sd_poly(c, [(25.36, 298), (231, 298), (224.64, 336), (19, 336)])
	on = cover(c, plate)
	face.paint(
		on, color=GOLD, metal=1.0, rough=0.2, coat=0.0, aniso=0.7, micro=0.0, fixed=1.0
	)
	# Pillowed, as pressed foil is: higher along its middle.
	across = np.clip((c.y - 317) / 19, -1, 1)
	face.height += raised(plate, 1.1, 1.3) + 0.9 * (1 - across**2) * on
	face.micro += 0.03 * brushed(c) * on
	groove(face, plate + 2.6, 0.4, 0.3)
	return face


def hardwood_back(c):
	"""White stock, lightly coated, the header band glossed."""
	face = Face(c)
	face.rough[...] = 0.55
	face.coat[...] = 0.15
	card_edge(face, 10)
	band = cover(c, c.y - 43)
	face.paint(band, rough=0.3, coat=0.7)
	groove(face, c.y - 43, 0.35, 0.12)
	return face


def classic_front(c):
	"""Uncoated cream cardboard, printed flat, a little worn at the corners."""
	face = Face(c)
	face.rough[...] = 0.92
	face.coat[...] = 0.0
	edge = card_edge(face, 8, drop=0.5, width=1.1)
	# The picture, pressed in a hair.
	window = sd_rrect(c, 11, 13, 226, 252, 3)
	face.paint(cover(c, window), rough=0.7)
	groove(face, window, 0.5, 0.12)
	face.tone *= 1 + 0.03 * (noise(c, 28, 33, octaves=2) - 0.5)
	# Years of handling: the edges toned, the corners rubbed pale and soft.
	rough_edge = noise(c, 3.5, 31, octaves=2)
	face.tone *= 1 - 0.07 * smooth((edge + 7) / 7) * (0.5 + rough_edge)
	for cx, cy in ((0, 0), (W, 0), (0, H), (W, H)):
		d = np.hypot(c.x - cx, c.y - cy)
		wear = smooth((15 - d) / 9) * smooth((noise(c, 2.2, 32 + cx + cy, octaves=2) - 0.32) / 0.3)
		face.tone *= 1 + 0.22 * wear
		face.height -= 0.5 * wear
	return face


def classic_back(c):
	"""Raw grey board: coarse, flecked, no coating at all."""
	face = Face(c)
	face.rough[...] = 1.0
	face.coat[...] = 0.0
	edge = card_edge(face, 8, drop=0.5, width=1.1)
	face.tone *= 1 + 0.05 * (noise(c, 24, 43, octaves=2) - 0.5)
	face.tone *= 1 - 0.08 * smooth((edge + 8) / 8) * (0.5 + noise(c, 3.5, 41, octaves=2))
	for cx, cy in ((0, 0), (W, 0), (0, H), (W, H)):
		d = np.hypot(c.x - cx, c.y - cy)
		wear = smooth((14 - d) / 9) * smooth((noise(c, 2.2, 42 + cx + cy, octaves=2) - 0.32) / 0.3)
		face.tone *= 1 + 0.2 * wear
	return face


def chrome_panel(x, y):
	"""What chrome mirrors: a studio of long soft lights, bright and dark by
	turns, a touch cool."""
	t = math.radians(38)
	u = ((x - W / 2) * math.cos(t) + (y - H / 2) * math.sin(t)) / 205
	level = 0.16 + 0.95 * (0.5 + 0.5 * np.cos(2 * math.pi * (u + 0.1))) ** 1.6
	level += 1.3 * np.exp(-(((u + 0.12) / 0.05) ** 2))
	return level[..., None] * np.array([0.93, 0.965, 1.0], dtype=np.float32)


# The name band, under the picture (whose foot is at 265).
CHROME_BAND = [(0, 266), (250, 254), (250, 322), (0, 334)]
CHROME_BAND_COLOR = [(0, 270), (250, 258), (250, 318), (0, 330)]


def chrome_front(c):
	face = Face(c)
	# Chromium board, everywhere: a mirror with a lattice cut into it that
	# thins out behind the player.
	face.color[...] = hex_linear("#eef1f4")[None, None, :]
	face.metal[...] = 1.0
	face.rough[...] = 0.11
	face.coat[...] = 0.0
	face.fixed[...] = 1.0
	edge = card_edge(face, 10, drop=0.5, width=1.0)
	face.height += 7.0 * (noise(c, 130, 50, octaves=2) - 0.5)
	fade = smooth((np.hypot(c.x - 125, c.y - 132) - 68) / 95)
	for sign in (1, -1):
		t = math.radians(60 * sign)
		u = c.x * math.cos(t) + c.y * math.sin(t)
		line = np.abs(((u / 10.0) % 1.0) - 0.5) * 10.0
		face.height -= 0.42 * np.clip(1 - line / 0.75, 0, 1) * fade
	# A raised rim around the edge.
	face.height += 1.0 * smooth((edge + 4.6) / 1.4)

	# The name band: lacquered, standing off the chrome, two white rails.
	band = sd_poly(c, CHROME_BAND)
	inner = sd_poly(c, CHROME_BAND_COLOR)
	on = cover(c, band)
	face.paint(on, metal=0.0, rough=0.25, coat=1.0, fixed=0.0, micro=0.0)
	lifted = raised(band, 1.7, 1.3) - 0.45 * smooth(-inner / 0.9)
	face.height = face.height * (1 - on) + (lifted + 0.4) * on
	# (Light is laid over the band only: the chrome has its own in the art,
	# and its lattice must not be shaded onto the player.)
	return face


def chrome_back(c):
	"""Dark soft-touch stock."""
	face = Face(c)
	face.rough[...] = 0.5
	face.coat[...] = 0.25
	card_edge(face, 10)
	return face


CLEAN_PANEL = 278  # the top of the name's panel, which the player stands on


def clean_front(c, pinstripe=False):
	"""Full gloss, a hairline along the top of the name's panel, a foil bead
	for the frame. `pinstripe`: with the pinstripe that is pressed into the
	color above the panel (PRINTS: it goes under the player)."""
	face = Face(c)
	face.rough[...] = 0.26
	face.coat[...] = 0.8
	card_edge(face, 10)
	groove(face, CLEAN_PANEL - c.y, 0.4, 0.12)
	if pinstripe:
		t = math.radians(-28)
		u = c.x * math.cos(t) + c.y * math.sin(t)
		stripe = np.clip(1 - np.abs(((u / 5.0) % 1.0) - 0.5) * 5.0 / 0.6, 0, 1)
		face.micro -= 0.16 * stripe * cover(c, c.y - (CLEAN_PANEL - 1.2))
	# The frame: a rounded bead.
	frame = np.abs(sd_rrect(c, 8, 8, 234, 334, 5) + 0.75)
	face.height += 0.75 * np.clip(1 - (frame / 0.95) ** 2, 0, 1)
	return face


def clean_back(c):
	"""Matte white stock."""
	face = Face(c)
	face.rough[...] = 0.7
	face.coat[...] = 0.08
	card_edge(face, 10)
	return face


# name: (the painting, {"studio": the light, "light": how the light is laid})
FACES = {
	"classic/front": (classic_front, {"light": dict(shade=1.15, shine=0.5, lift=0.8)}),
	"classic/back": (classic_back, {"light": dict(shade=1.25, shine=0.4, lift=0.8)}),
	"hardwood/front": (
		hardwood_front,
		{"studio": dict(panel=hardwood_panel), "light": dict(shade=0.7, shine=0.8)},
	),
	"hardwood/back": (hardwood_back, {"light": dict(shade=0.8, shine=0.6)}),
	"chrome/front": (
		chrome_front,
		{"studio": dict(panel=chrome_panel), "light": dict(shade=0.9, shine=1.0)},
	),
	"chrome/back": (chrome_back, {"light": dict(shade=0.8, shine=1.3, lift=1.2)}),
	"clean/front": (clean_front, {"light": dict(shade=0.75, shine=0.9)}),
	"clean/back": (clean_back, {"light": dict(shade=0.8, shine=0.5)}),
}

# What is pressed into a face behind the player: the face painted with it. It
# is rendered beside the plain face, and what it adds to the light is saved as
# `<name>-print`, a picture the design draws before the player.
PRINTS = {
	"clean/front": lambda c: clean_front(c, pinstripe=True),
}

# Fine textures that repeat: name: (the painting, its size in card units,
# how its light is laid). Laid over a design as a tiled image piece.
TILES = {
	"paper": (paper_tile, 100, dict(shade=1.15, shine=0.5, lift=0.8)),
	"board": (board_tile, 100, dict(shade=1.3, shine=0.4, lift=0.8)),
	"twill": (twill_tile, 50, dict(shade=1.0, shine=1.6, lift=1.4)),
}
