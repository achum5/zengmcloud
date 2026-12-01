# The faces of the designs for the seasons from 2019 on
# (src/common/cardTemplateModern.ts), painted for relief.py the way designs.py
# paints the first four. Sizes are in card units and match the pieces there.
#
# Nothing on a card crosses the player (src/common/cardHead.ts): what is
# pressed into a face where he stands goes in a picture of its own (PRINTS),
# drawn before him. The light laid over him is only a smooth gloss there.
import math

import numpy as np

from designs import card_edge, groove
from relief import Face, cover, raised, sd_circle, sd_poly, sd_rrect, smooth


def sd_arch(c, x, y, w, h):
	"""An arched window: a half circle on a rectangle (negative inside)."""
	r = w / 2
	return np.minimum(sd_circle(c, x + r, y + r, r), sd_rrect(c, x, y + r, w, h - r))


def bead(sd, width, height):
	"""A rounded bead `width` wide, lying just inside a shape's outline."""
	return height * np.clip(1 - ((sd + width / 2) / (width / 2)) ** 2, 0, 1)


def stitches(c, sd, inset, pitch=2.6, share=0.62, width=0.38, along=None):
	"""A line of stitches `inset` inside a shape's outline, as how much of
	each texel is thread. `along`: what the stitches are counted off by (down
	and across the card together, if not given: right for a box)."""
	line = np.exp(-(((sd + inset) / width) ** 2))
	along = c.x + c.y if along is None else along
	dash = ((along / pitch) % 1.0) < share
	return line * dash


def plain_back(rough, coat, band=None, radius=10):
	"""A back: its stock, and a header band glossed if it has one."""

	def paint(c):
		face = Face(c)
		face.rough[...] = rough
		face.coat[...] = coat
		card_edge(face, radius)
		if band is not None:
			face.paint(cover(c, c.y - band), rough=0.3, coat=0.7)
			groove(face, c.y - band, 0.35, 0.12)
		return face

	return paint


# ------------------------------------------------------------------- Arch --

ARCH_WINDOW = (24, 14, 202, 262)
ARCH_RIM = (21, 11, 208, 265)


def arch_front(c, lines=False):
	"""Uncoated cream stock; the window pressed into it and glossed, a bead
	round it, a sill under it. `lines`: with the lines pressed into the
	window's color inside its edge (PRINTS: they go under the player)."""
	face = Face(c)
	face.rough[...] = 0.92
	face.coat[...] = 0.0
	card_edge(face, 10)
	window = sd_arch(c, *ARCH_WINDOW)
	rim = sd_arch(c, *ARCH_RIM)
	face.paint(cover(c, rim), rough=0.3, coat=0.75)
	face.height += bead(rim, 3.0, 0.75) * (window > 0)
	face.paint(cover(c, window), rough=0.24, coat=0.85)
	face.height -= 0.45 * smooth(-window / 1.0)
	# The sill.
	sill = sd_rrect(c, 16, 276, 218, 2.5, 0.6)
	face.paint(cover(c, sill), rough=0.3, coat=0.75)
	face.height = np.maximum(face.height, raised(sill, 0.7, 0.7))
	# A hairline pressed round the card.
	groove(face, sd_rrect(c, 6, 6, 238, 338, 6), 0.4, 0.14)
	if lines:
		for k, depth in enumerate((0.2, 0.15, 0.11, 0.08), start=1):
			face.micro -= depth * np.exp(-(((window + 5.5 * k) / 0.42) ** 2))
	return face


# ---------------------------------------------------------------- Rafters --

BANNER = [(14, -30), (62, -30), (62, 292), (38, 270.1), (14, 292)]
RAFTERS_BAND = 304


def rafters_front(c, cloth=False):
	"""A glossy card, a hairline along the top of its band. `cloth`: with
	the banner as cloth - no gloss, hanging in soft folds, a hem stitched
	inside its edge (PRINTS: its lettering is under those folds)."""
	face = Face(c)
	face.rough[...] = 0.28
	face.coat[...] = 0.75
	card_edge(face, 10)
	groove(face, RAFTERS_BAND - c.y, 0.4, 0.12)
	if cloth:
		banner = sd_poly(c, BANNER)
		on = cover(c, banner)
		face.paint(on, rough=0.92, coat=0.0)
		across = (c.x - 14) / 48
		down = np.clip(c.y / 292, 0, 1)
		# Folds that run its length, wandering a little, deeper toward the
		# foot where nothing holds it flat.
		wave = np.sin(2 * math.pi * (across * 1.45 + 0.13 * np.sin(down * 5.0) + 0.1))
		wave += 0.35 * np.sin(2 * math.pi * (across * 3.1 - 0.2 * down))
		face.height += (0.9 * wave * (0.3 + 0.7 * down)) * smooth(-banner / 2.5)
		# The weave, and the hem's stitches.
		u = (c.x + c.y) / 0.55
		v = (c.x - c.y) / 0.55
		face.micro += 0.012 * np.sin(2 * math.pi * u) * np.sin(2 * math.pi * v) * on
		thread = stitches(c, banner, 2.2, pitch=2.2, share=0.6, width=0.3, along=c.y)
		face.micro += 0.1 * thread
		face.tone *= 1 - 0.3 * thread
	return face


# ------------------------------------------------------------------- Disc --

DISC = (125, 146, 114)


def disc_front(c, pressed=False):
	"""White stock at full gloss. `pressed`: with the disc pressed in inside
	its ring, the ring a bead, and fine grooves round the disc like a
	record's (PRINTS: his hair can rise over the disc's edge)."""
	face = Face(c)
	face.rough[...] = 0.2
	face.coat[...] = 0.9
	card_edge(face, 10)
	if pressed:
		x, y, r = DISC
		disc = sd_circle(c, x, y, r)
		ring = sd_circle(c, x, y, r + 4)
		face.height += bead(ring, 4.0, 0.7) * (disc > 0)
		face.height -= 0.4 * smooth(-disc / 1.2)
		far = np.hypot(c.x - x, c.y - y)
		line = np.abs(((far / 2.6) % 1.0) - 0.5) * 2.6
		face.micro -= 0.16 * np.clip(1 - line / 0.5, 0, 1) * cover(c, disc + 3.5)
	return face


# ------------------------------------------------------------------- Mesh --

MESH_TAG = (14, 278, 222, 60, 3)
MESH_PANEL = 20


def mesh_front(c, holes=False):
	"""A jersey: a ribbed panel down each side, a seam where it meets the
	body, a twill tag standing off it, stitched round its edge. `holes`:
	with the body's mesh (PRINTS: it goes under the player)."""
	face = Face(c)
	face.rough[...] = 0.5
	face.coat[...] = 0.2
	card_edge(face, 10)
	body = np.ones((c.h, c.w), dtype=np.float32)
	for x0, seam in ((0, MESH_PANEL), (250 - MESH_PANEL, 250 - MESH_PANEL)):
		on = cover(c, sd_rrect(c, x0, -10, MESH_PANEL, 370))
		body *= 1 - on
		face.paint(on, rough=0.85, coat=0.0)
		face.micro += 0.05 * np.sin(2 * math.pi * c.x / 1.3) * on
		# The seam: a welt, and a line of stitches beside it on the body.
		face.height += 0.4 * np.exp(-(((c.x - seam) / 0.9) ** 2))
		side = 1.6 if x0 == 0 else -1.6
		thread = np.exp(-(((c.x - seam - side) / 0.3) ** 2)) * ((c.y / 2.4) % 1.0 < 0.6)
		face.micro += 0.1 * thread
		face.tone *= 1 - 0.22 * thread
	tag = sd_rrect(c, *MESH_TAG)
	on = cover(c, tag)
	body *= 1 - cover(c, tag - 1.5)
	face.paint(on, rough=0.9, coat=0.0, micro=0.0)
	face.height = face.height * (1 - on) + raised(tag, 0.75, 0.9) * on
	# Twill: a fine weave on the diagonal.
	face.micro += 0.016 * np.sin(2 * math.pi * (c.x + c.y) / 0.8) * on
	thread = stitches(c, tag, 2.6)
	face.micro += 0.12 * thread
	face.tone *= 1 - 0.42 * thread
	if holes:
		px, py = 3.3, 2.86
		row = np.floor(c.y / py)
		u = c.x / px + (row % 2) * 0.5
		dx = (u - np.floor(u) - 0.5) * px
		dy = (c.y / py - row - 0.5) * py
		hole = smooth((0.92 - np.hypot(dx, dy)) / 0.4)
		face.micro -= 0.36 * hole * body
	return face


# ------------------------------------------------------------------ Slate --

SLATE_WINDOW = [(26, 12), (238, 12), (238, 260), (224, 274), (12, 274), (12, 26)]
SLATE_RIM = [
	(24.7, 10.5),
	(239.5, 10.5),
	(239.5, 261.35),
	(225.3, 275.5),
	(10.5, 275.5),
	(10.5, 24.65),
]
SLATE_CELLS = (148, 285, 90, 33, 1)


def slate_front(c, marks=False):
	"""Soft-touch dark stock with a grid pressed into it; the window pressed
	in and glossed, a fine bead round it; the numbers' panel pressed in.
	`marks`: with the grid's crossings marked on the window's color (PRINTS:
	they go under the player)."""
	face = Face(c)
	face.rough[...] = 0.6
	face.coat[...] = 0.2
	card_edge(face, 10)
	window = sd_poly(c, SLATE_WINDOW)
	rim = sd_poly(c, SLATE_RIM)
	outside = 1 - cover(c, rim)
	for along in (c.x, c.y):
		off = along % 10.0
		line = np.exp(-((np.minimum(off, 10.0 - off) / 0.32) ** 2))
		face.micro -= 0.1 * line * outside
	face.paint(cover(c, rim), rough=0.25, coat=0.8)
	face.height += bead(rim, 1.5, 0.5) * (window > 0)
	face.paint(cover(c, window), rough=0.24, coat=0.85, micro=0.0)
	face.height -= 0.4 * smooth(-window / 1.0)
	cells = sd_rrect(c, *SLATE_CELLS)
	face.height -= 0.3 * smooth(-cells / 0.8)
	face.micro *= 1 - cover(c, cells)
	if marks:
		ox = (c.x - 5) % 20.0
		oy = (c.y - 5) % 20.0
		dx = np.minimum(ox, 20.0 - ox)
		dy = np.minimum(oy, 20.0 - oy)
		cross = np.exp(-((dx / 0.3) ** 2)) * (dy < 2.4) + np.exp(-((dy / 0.3) ** 2)) * (dx < 2.4)
		face.micro -= 0.16 * np.clip(cross, 0, 1) * cover(c, window + 2.5)
	return face


# name: (the painting, {"studio": the light, "light": how the light is laid})
FACES = {
	"arch/front": (arch_front, {"light": dict(shade=0.9, shine=0.8)}),
	"arch/back": (plain_back(0.92, 0.0), {"light": dict(shade=1.1, shine=0.5, lift=0.8)}),
	"rafters/front": (rafters_front, {"light": dict(shade=0.75, shine=0.9)}),
	"rafters/back": (plain_back(0.6, 0.12, band=52), {"light": dict(shade=0.8, shine=0.6)}),
	"disc/front": (disc_front, {"light": dict(shade=0.75, shine=1.0)}),
	"disc/back": (plain_back(0.35, 0.5), {"light": dict(shade=0.8, shine=0.7)}),
	"mesh/front": (mesh_front, {"light": dict(shade=0.9, shine=0.6)}),
	"mesh/back": (plain_back(0.85, 0.0, band=52), {"light": dict(shade=1.0, shine=0.5)}),
	"slate/front": (slate_front, {"light": dict(shade=0.8, shine=0.9)}),
	"slate/back": (plain_back(0.6, 0.2), {"light": dict(shade=0.8, shine=0.4, lift=0.35)}),
}

# What is pressed into a face behind the player (see designs.PRINTS).
PRINTS = {
	"arch/front": lambda c: arch_front(c, lines=True),
	"rafters/front": lambda c: rafters_front(c, cloth=True),
	"disc/front": lambda c: disc_front(c, pressed=True),
	"mesh/front": lambda c: mesh_front(c, holes=True),
	"slate/front": lambda c: slate_front(c, marks=True),
}
