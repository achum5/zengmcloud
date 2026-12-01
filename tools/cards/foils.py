# The foil of each shiny version: a sheet of foil board pressed with its own
# pattern, mirroring a room of colored light. Each is rendered three times,
# the light moved a step across between them, so a card tilted in the game
# leans from one to the next.
import math

import numpy as np

from relief import Face, H, W, cells, hex_linear, hsv, noise, smooth

D = 900.0  # the light panel is this far above the card, in card units


def room(hue=(0.0, 1.0), sat=0.6, period=250.0, angle=24.0, dim=0.16, bars=1.0, white=0.0):
	"""The light a foil mirrors: bands of color running across, brighter and
	dimmer by turns, and a couple of white strips. `hue` is where the colors
	start and how far around the wheel they go (1 is the whole rainbow)."""

	def paint(x, y, shift=(0.0, 0.0)):
		x = x - shift[0]
		y = y - shift[1]
		t = math.radians(angle)
		u = ((x - W / 2) * math.cos(t) + (y - H / 2) * math.sin(t)) / period
		v = (-(x - W / 2) * math.sin(t) + (y - H / 2) * math.cos(t)) / period
		if hue[1] >= 1:
			h = hue[0] + u
		else:
			# Back and forth over part of the wheel, so it never jumps.
			h = hue[0] + hue[1] * (0.5 - 0.5 * np.cos(2 * math.pi * u))
		level = dim + (1 - dim) * (0.5 + 0.5 * np.cos(2 * math.pi * (u * 2 + 0.15))) ** 1.5
		level = level * (0.75 + 0.25 * np.cos(2 * math.pi * v * 0.7))
		rgb = hsv(h, sat, level)
		strip = np.exp(-(((u - 0.08) / 0.045) ** 2)) + 0.7 * np.exp(-(((u + 0.62) / 0.03) ** 2))
		strip += 0.7 * np.exp(-(((u - 0.71) / 0.03) ** 2))
		rgb = rgb * (1 - white) + white * level[..., None]
		return rgb + bars * 1.6 * strip[..., None]

	return paint


def sheet(c, color, rough=0.14):
	face = Face(c)
	face.color[...] = hex_linear(color)[None, None, :]
	face.metal[...] = 1.0
	face.rough[...] = rough
	face.coat[...] = 0.0
	face.fixed[...] = 1.0
	return face


def silver(c):
	"""Smooth foil board, never quite flat: the room's colors run across it
	in long soft streaks."""
	face = sheet(c, "#e6e9ee", 0.12)
	face.height += 1.4 * (noise(c, 160, 11, octaves=2) - 0.5)
	return face


def blue(c):
	"""Waves: fine ripples that swing as they cross the card."""
	face = sheet(c, "#c9dcff", 0.13)
	t = math.radians(32)
	u = c.x * math.cos(t) + c.y * math.sin(t)
	v = -c.x * math.sin(t) + c.y * math.cos(t)
	u = u + 11 * np.sin(2 * math.pi * v / 120) + 4 * np.sin(2 * math.pi * v / 43 + 1)
	face.height += 0.36 * np.sin(2 * math.pi * u / 16.0)
	face.height += 5.0 * (noise(c, 120, 21) - 0.5)
	return face


def green(c):
	"""Cracked ice: shards, each tipped its own way."""
	face = sheet(c, "#c8f2d6", 0.1)
	rng = np.random.default_rng(31)
	index, mx, my, _ = cells(c, 21, 31, jitter=1.0)
	n = int(index.max()) + 1
	sx = (rng.random(n, dtype=np.float32) - 0.5) * 0.3
	sy = (rng.random(n, dtype=np.float32) - 0.5) * 0.3
	face.height += sx[index] * (c.x - mx) + sy[index] * (c.y - my)
	return face


def orange(c):
	"""Pulse: rings spreading from behind the player."""
	face = sheet(c, "#ffd9b0", 0.12)
	r = np.hypot(c.x - 125, c.y - 150)
	a = np.arctan2(c.y - 150, c.x - 125)
	ring = np.sin(2 * math.pi * r / 15.0)
	spoke = 0.5 + 0.5 * np.cos(a * 16)
	face.height += 0.34 * ring * (0.55 + 0.45 * spoke)
	face.height += 4.0 * (noise(c, 120, 41) - 0.5)
	return face


def gold(c):
	"""A sunburst pressed into gold: rays from above the player."""
	face = sheet(c, "#f3c861", 0.16)
	r = np.hypot(c.x - 125, c.y - 105)
	a = np.arctan2(c.y - 105, c.x - 125)
	width = np.maximum(r, 12) * (2 * math.pi / 84)
	face.height += 0.16 * width * np.abs(((a / (2 * math.pi) * 84) % 1.0) * 2 - 1)
	face.height += 5.0 * (noise(c, 130, 51) - 0.5)
	return face


def black(c):
	"""The one of one: black lacquer full of gold and silver flake."""
	face = sheet(c, "#16161a", 0.08)
	rng = np.random.default_rng(61)
	index, mx, my, d = cells(c, 2.6, 61, jitter=1.0)
	n = int(index.max()) + 1
	sx = (rng.random(n, dtype=np.float32) - 0.5) * 0.7
	sy = (rng.random(n, dtype=np.float32) - 0.5) * 0.7
	kind = rng.random(n, dtype=np.float32)
	flake = (kind[index] > 0.45) & (d < 1.15)
	face.height += np.where(flake, sx[index] * (c.x - mx) + sy[index] * (c.y - my), 0)
	gold_flake = hex_linear("#ffd36a")
	silver_flake = hex_linear("#eef2f6")
	col = np.where((kind[index] > 0.7)[..., None], silver_flake[None, None, :], gold_flake[None, None, :])
	m = flake.astype(np.float32)
	face.paint(m, color=col, rough=0.1)
	face.height += 6.0 * (noise(c, 120, 62) - 0.5)
	return face


def insert(c):
	"""Award and honor cards: a burst of long facets around the player."""
	face = sheet(c, "#fff0c2", 0.1)
	r = np.hypot(c.x - 125, c.y - 150)
	a = np.arctan2(c.y - 150, c.x - 125)
	wedge = (a / (2 * math.pi) * 40) % 1.0
	width = np.maximum(r, 10) * (2 * math.pi / 40)
	face.height += 0.13 * width * np.abs(wedge * 2 - 1)
	ring = smooth((np.abs(((r / 34) % 1.0) - 0.5) - 0.42) / 0.06)
	face.height -= 0.5 * ring
	face.height += 4.0 * (noise(c, 120, 71) - 0.5)
	return face


# name: (paint, the room's light, how the render is laid over the printing
# and, if not as the rest, how finely its picture is saved)
FOILS = {
	# (Smooth all over, so its picture is saved finer: bands would show.)
	"silver": (
		silver,
		room(sat=0.42, white=0.3),
		dict(floor=0.34, gain=0.72, dark=0.1, quality=72, alpha_quality=85),
	),
	"blue": (
		blue,
		room(hue=(0.5, 0.28), sat=0.75, bars=1.2),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#2b67d1", wash_alpha=0.22),
	),
	"green": (
		green,
		room(hue=(0.22, 0.3), sat=0.75, bars=1.2),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#1f9a55", wash_alpha=0.22),
	),
	"orange": (
		orange,
		room(hue=(0.99, 0.16), sat=0.8, bars=1.2),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#ef7d22", wash_alpha=0.22),
	),
	"gold": (
		gold,
		room(hue=(0.085, 0.06), sat=0.85, bars=1.3, white=0.1),
		dict(floor=0.28, gain=1.0, dark=0.14, wash="#cf9a2c", wash_alpha=0.42),
	),
	"black": (
		black,
		room(sat=0.25, dim=0.02, bars=1.6, white=0.6),
		dict(floor=0.22, gain=1.0, dark=0.0, wash="#0c0c0f", wash_alpha=0.72),
	),
	"insert": (
		insert,
		room(hue=(0.08, 0.1), sat=0.45, dim=0.3, bars=1.4, white=0.35),
		dict(floor=0.4, gain=0.8, dark=0.03),
	),
}

# How far the light moves between the three renders, in card units.
STEP = (78.0, 26.0)
