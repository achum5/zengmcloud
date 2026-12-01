import type { CardFont, CardPiece } from "./cardTemplate.ts";

// WHAT THE GAME'S OWN CARD DESIGNS SHARE (cardTemplateDefaults.ts and the
// files of designs it lists): the pictures rendered in Blender, and the
// lettering.

export const FONT_DIR = "/fonts/cards";

// The parts of a design that are the same on every card - the card stock,
// wood, foil plates, chrome - and the light and gloss over the rest are
// rendered in Blender (tools/cards) and drawn as pictures the size of the
// card, each with a half-size copy for small cards.
export const rendered = (name: string): CardPiece => ({
	show: "image",
	x: 0,
	y: 0,
	w: 250,
	h: 350,
	src: `/img/cards/${name}.webp`,
	small: `/img/cards/${name}-s.webp`,
});
// A fine texture that repeats (paper grain), each copy `tile` units across.
export const tiled = (name: string, tile: number, opacity = 1): CardPiece => ({
	...rendered(name),
	tile,
	opacity,
});

export const OSWALD: CardFont[] = [
	{
		name: "Card Oswald",
		src: `${FONT_DIR}/oswald-latin-wght-normal.woff2`,
		weight: "200 700",
	},
];
export const PLEX: CardFont[] = [400, 500, 600, 700].map((w) => ({
	name: "Card Plex Condensed",
	src: `${FONT_DIR}/ibm-plex-sans-condensed-latin-${w}-normal.woff2`,
	weight: String(w),
}));
export const ARCHIVO: CardFont[] = [
	{
		name: "Card Archivo",
		src: `${FONT_DIR}/archivo-latin-wght-normal.woff2`,
		weight: "100 900",
	},
	{
		name: "Card Archivo",
		src: `${FONT_DIR}/archivo-latin-wght-italic.woff2`,
		weight: "100 900",
		style: "italic",
	},
];
export const BARLOW: CardFont[] = [
	...[500, 700, 800].map((w) => ({
		name: "Card Barlow Condensed",
		src: `${FONT_DIR}/barlow-condensed-latin-${w}-normal.woff2`,
		weight: String(w),
	})),
	...[700, 800].map((w) => ({
		name: "Card Barlow Condensed",
		src: `${FONT_DIR}/barlow-condensed-latin-${w}-italic.woff2`,
		weight: String(w),
		style: "italic" as const,
	})),
];
export const INTER: CardFont[] = [
	{
		name: "Card Inter",
		src: `${FONT_DIR}/inter-latin-wght-normal.woff2`,
		weight: "100 900",
	},
];
// (The variable file's weights; its other axes are left at their defaults.)
export const FRAUNCES: CardFont[] = [
	{
		name: "Card Fraunces",
		src: `${FONT_DIR}/fraunces-latin-wght-normal.woff2`,
		weight: "100 900",
	},
];
export const SAIRA: CardFont[] = [600, 800].map((w) => ({
	name: "Card Saira Condensed",
	src: `${FONT_DIR}/saira-condensed-latin-${w}-normal.woff2`,
	weight: String(w),
}));
