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


def milestone(c):
	"""Career milestones: rows of chevrons, like service stripes, folded so
	each arm leans its own way."""
	face = sheet(c, "#f7d6cc", 0.13)
	band, arm, steep = 16.0, 36.0, 0.7
	zig = np.abs(((c.x - 125) / arm) % 1.0 - 0.5) * arm * steep
	v = (c.y + zig) / band
	face.height += 0.5 * np.abs((v % 1.0) * 2 - 1)
	face.height += 4.0 * (noise(c, 120, 81) - 0.5)
	return face


def game(c):
	"""Big games: bars of light struck across the card, no two as wide or
	tipped alike."""
	face = sheet(c, "#ecd6ff", 0.11)
	rng = np.random.default_rng(91)
	t = math.radians(62)
	u = c.x * math.cos(t) + c.y * math.sin(t)
	v = -c.x * math.sin(t) + c.y * math.cos(t)
	edges = np.cumsum(rng.uniform(2.5, 9.5, 160).astype(np.float32)) - 40
	index = np.clip(np.searchsorted(edges, u), 1, len(edges) - 1)
	mid = (edges[index - 1] + edges[index]) / 2
	lean = (rng.random(len(edges), dtype=np.float32) - 0.5) * 0.26
	along = (rng.random(len(edges), dtype=np.float32) - 0.5) * 0.05
	face.height += lean[index] * (u - mid) + along[index] * (v / 10)
	face.height += 4.0 * (noise(c, 120, 92) - 0.5)
	return face


def playoffs(c):
	"""The playoffs: a field of small domes, each a point of light, like the
	bulbs round an arena's board."""
	face = sheet(c, "#ffd2d2", 0.1)
	pitch, radius = 11.0, 4.7
	row = np.round(c.y / (pitch * 0.866))
	x = c.x - (row % 2) * pitch / 2
	dx = x - np.round(x / pitch) * pitch
	dy = c.y - row * pitch * 0.866
	d2 = (dx * dx + dy * dy) / (radius * radius)
	face.height += 0.5 * np.maximum(0, 1 - d2)
	face.height += 2.5 * (noise(c, 150, 101) - 0.5)
	return face


def draft(c):
	"""Draft picks: a checkerboard, the squares tipped two ways by turns."""
	face = sheet(c, "#c9f0f0", 0.12)
	size = 12.0
	i = np.floor(c.x / size)
	j = np.floor(c.y / size)
	way = np.where((i + j) % 2 == 0, 1.0, -1.0).astype(np.float32)
	mx = (i + 0.5) * size
	my = (j + 0.5) * size
	face.height += way * (0.04 * (c.x - mx) + 0.018 * (c.y - my))
	face.height += 4.0 * (noise(c, 120, 111) - 0.5)
	return face


def leader(c):
	"""Team leaders: rows of pennants, point down, each one and the gap
	beside it tipped opposite ways."""
	face = sheet(c, "#d5d9e0", 0.12)
	side, tall = 18.0, 24.0
	q = c.y / tall
	p = c.x / side - q / 2
	i = np.floor(p)
	j = np.floor(q)
	down = (p - i) + (q - j) < 1.0
	third = np.where(down, 1.0 / 3.0, 2.0 / 3.0).astype(np.float32)
	mx = (i + third) * side + (j + third) * side / 2
	my = (j + third) * tall
	way = np.where(down, 1.0, -1.0).astype(np.float32)
	face.height += way * (0.028 * (c.x - mx) + 0.04 * (c.y - my))
	face.height += 4.0 * (noise(c, 120, 121) - 0.5)
	return face


def feat(c):
	"""Big seasons: a honeycomb, each cell tipped one of three ways, so a
	third of them light together."""
	face = sheet(c, "#ffd0ea", 0.11)
	size = 9.0
	q = (math.sqrt(3) / 3 * c.x - c.y / 3) / size
	r = (2 / 3 * c.y) / size
	# The cell a spot is in: round the three cube coordinates, then mend
	# the one that was rounded furthest.
	x, z = q, r
	y = -x - z
	rx, ry, rz = np.round(x), np.round(y), np.round(z)
	dx, dy, dz = np.abs(rx - x), np.abs(ry - y), np.abs(rz - z)
	rx = np.where((dx > dy) & (dx > dz), -ry - rz, rx)
	rz = np.where((dz > dy) & ~((dx > dy) & (dx > dz)), -rx - ry, rz)
	mx = size * math.sqrt(3) * (rx + rz / 2)
	my = size * 1.5 * rz
	way = np.radians(((rx - rz) % 3) * 120.0 + 30.0)
	face.height += 0.055 * ((c.x - mx) * np.cos(way) + (c.y - my) * np.sin(way))
	face.height += 4.0 * (noise(c, 120, 141) - 0.5)
	return face


def farewell(c):
	"""A farewell: rows of fans, each over the row above it, ribbed from its
	middle - the plasterwork over an old stage."""
	face = sheet(c, "#dcbf96", 0.14)
	pitch, drop = 46.0, 20.0
	reach = pitch / 2
	ribs = 9
	r = np.full(c.x.shape, -1.0, dtype=np.float32)
	a = np.zeros_like(r)
	last = np.floor((c.y + reach) / drop)
	# The lowest fan a spot is inside is the one on top there.
	for back in range(4):
		j = last - back
		off = (j % 2) * pitch / 2
		cx = np.round((c.x - off) / pitch) * pitch + off
		cy = j * drop
		d = np.hypot(c.x - cx, c.y - cy)
		take = (r < 0) & (d <= reach)
		r = np.where(take, d, r)
		a = np.where(take, np.arctan2(cy - c.y, c.x - cx), a)
	r = np.maximum(r, 0)
	width = np.maximum(r, 1.5) * (math.pi / ribs)
	face.height += 0.1 * width * np.abs(((a / math.pi * ribs) % 1.0) * 2 - 1)
	face.height += 0.9 * r / reach
	face.height += 3.0 * (noise(c, 140, 132) - 0.5)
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
	# The other kinds of special cards (src/common/cardKinds.ts).
	"milestone": (
		milestone,
		room(hue=(0.96, 0.07), sat=0.4, dim=0.24, bars=1.3, white=0.2),
		dict(floor=0.32, gain=0.9, dark=0.08, wash="#d98f84", wash_alpha=0.2),
	),
	"game": (
		game,
		room(hue=(0.76, 0.2), sat=0.78, bars=1.3),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#9b2fd0", wash_alpha=0.2),
	),
	"playoffs": (
		playoffs,
		room(hue=(0.94, 0.08), sat=0.8, dim=0.05, bars=2.2, white=0.12),
		dict(floor=0.3, gain=1.0, dark=0.16, wash="#c2182f", wash_alpha=0.22, quality=44),
	),
	"draft": (
		draft,
		room(hue=(0.42, 0.12), sat=0.7, bars=1.2),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#16a2b0", wash_alpha=0.2),
	),
	"leader": (
		leader,
		room(hue=(0.6, 0.05), sat=0.2, dim=0.03, bars=1.5, white=0.5),
		dict(floor=0.34, gain=0.85, dark=0.1, wash="#262a33", wash_alpha=0.62),
	),
	"feat": (
		feat,
		room(hue=(0.87, 0.07), sat=0.75, bars=1.3),
		dict(floor=0.3, gain=0.9, dark=0.12, wash="#d0308f", wash_alpha=0.22),
	),
	"farewell": (
		farewell,
		room(hue=(0.065, 0.03), sat=0.4, dim=0.2, bars=1.3, white=0.26),
		dict(floor=0.33, gain=0.85, dark=0.1, wash="#6a482c", wash_alpha=0.46),
	),
}

# How far the light moves between the three renders, in card units.
STEP = (78.0, 26.0)
