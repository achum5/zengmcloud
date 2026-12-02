import type { CardFont, CardPiece, CardTemplate } from "./cardTemplate.ts";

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
export const PLEX_MONO: CardFont[] = [500, 700].map((w) => ({
	name: "Card Plex Mono",
	src: `${FONT_DIR}/ibm-plex-mono-latin-${w}-normal.woff2`,
	weight: String(w),
}));
export const PLAYFAIR: CardFont[] = [
	{
		name: "Card Playfair",
		src: `${FONT_DIR}/playfair-display-latin-wght-normal.woff2`,
		weight: "400 900",
	},
];
export const CINZEL: CardFont[] = [
	{
		name: "Card Cinzel",
		src: `${FONT_DIR}/cinzel-latin-wght-normal.woff2`,
		weight: "400 900",
	},
];
export const OUTFIT: CardFont[] = [
	{
		name: "Card Outfit",
		src: `${FONT_DIR}/outfit-latin-wght-normal.woff2`,
		weight: "100 900",
	},
];

// Old printing: a fine dot screen over everything.
export const PRINT_DOTS =
	"radial-gradient(rgba(60, 40, 10, 0.1) 0.6px, transparent 0.9px) 0 0 / 3px 3px";

// ------------------------------------------------------------------ backs
//
// The backs of the designs after the first four share one layout (his name,
// a line about him, five facts, the season in big numbers, his seasons, six
// ratings, a last line) and differ in their stock, lettering and how the
// name and the big numbers are set.

export type BackLook = {
	// The stock, the ink, softer ink for labels, and the rules between rows.
	paper: string;
	ink: string;
	soft: string;
	faint: string;
	// Lettering: the name's, and everything else's.
	head: string;
	headWeight: number;
	body: string;
	// The name in a band of the team's color across the top (or on the
	// stock, over a rule), and set in the middle (or from the left).
	band?: boolean;
	centered?: boolean;
	// The big numbers: in a filled box, in an outlined one, or between rules.
	numbers: "filled" | "outlined" | "ruled";
	// Corners of the boxes.
	radius: number;
	// On dark stock: what the rule under the name and the ratings' bars are
	// drawn in, and the filled box and its labels (the team's darkest color
	// would not show).
	accent?: string;
	fill?: string;
	fillLabel?: string;
	// Printed on the stock under everything (a pattern the lettering sits on).
	under?: CardPiece[];
	// Laid over everything: the stock's grain and the light.
	over: CardPiece[];
};

export const back = (look: BackLook): CardTemplate["back"] => {
	const align = look.centered ? ("center" as const) : ("left" as const);
	const onBand = look.band ? "teamInk" : look.ink;
	const underBand = look.band ? "teamInk" : look.soft;
	const accent = look.accent ?? "teamDark";
	return {
		background: look.paper,
		pieces: [
			...(look.under ?? []),
			...(look.band
				? [
						{
							show: "box" as const,
							x: 0,
							y: 0,
							w: 250,
							h: 52,
							background: "team0",
						},
						{
							show: "box" as const,
							x: 0,
							y: 52,
							w: 250,
							h: 2.5,
							background: "team1",
						},
					]
				: []),
			{
				show: "text",
				text: "{name}",
				x: look.centered ? 32 : 15,
				y: 13,
				w: 186,
				h: 21,
				color: onBand,
				font: look.head,
				weight: look.headWeight,
				size: 16,
				upper: true,
				align,
				letters: 16,
			},
			{
				show: "text",
				text: "{card}",
				x: 200,
				y: 16,
				w: 35,
				h: 14,
				color: underBand,
				opacity: look.band ? 0.8 : 1,
				font: look.body,
				weight: 600,
				size: 10,
				align: "right",
			},
			{
				show: "text",
				text: "{region} {team} · {posLong} · #{num}",
				x: 15,
				y: 34,
				w: 220,
				h: 13,
				color: underBand,
				opacity: look.band ? 0.85 : 1,
				font: look.body,
				size: 8.5,
				align,
				letters: 46,
			},
			...(look.band
				? []
				: [
						{
							show: "box" as const,
							x: 15,
							y: 51,
							w: 220,
							h: 2,
							background: accent,
						},
					]),
			...(
				[
					["Height", "{ht}", 15, 59],
					["Weight", "{wt}", 80, 59],
					["Born", "{bornFull}", 145, 59],
					["College", "{college}", 15, 83],
					["Draft", "{draft}", 115, 83],
				] as const
			).flatMap(([label, value, x, y]) => [
				{
					show: "text" as const,
					text: label,
					x,
					y,
					w: 120,
					h: 9,
					color: look.soft,
					font: look.body,
					weight: 500,
					size: 7,
					upper: true,
					spacing: 0.6,
				},
				{
					show: "text" as const,
					text: value,
					x,
					y: y + 9,
					w: x === 145 ? 90 : 120,
					h: 12,
					color: look.ink,
					font: look.body,
					weight: 500,
					size: 8.8,
					letters: x === 145 ? 18 : 24,
				},
			]),
			...(look.numbers === "ruled"
				? [
						{
							show: "box" as const,
							x: 15,
							y: 108,
							w: 220,
							h: 1,
							background: look.faint,
						},
						{
							show: "box" as const,
							x: 15,
							y: 147,
							w: 220,
							h: 1,
							background: look.faint,
						},
					]
				: []),
			{
				show: "line",
				x: 15,
				y: 108,
				w: 220,
				h: 40,
				radius: look.radius,
				...(look.numbers === "filled"
					? { background: look.fill ?? "teamDark" }
					: {}),
				...(look.numbers === "outlined"
					? { border: `1.5px solid ${accent}` }
					: {}),
				columns: ["pts", "ast", "trb", "tpp"],
				color: look.numbers === "filled" ? "#ffffff" : look.ink,
				labelColor:
					look.numbers === "filled"
						? (look.fillLabel ?? "teamLight")
						: look.soft,
				font: look.head,
				weight: look.headWeight,
				size: 16,
			},
			{
				show: "stats",
				x: 15,
				y: 154,
				w: 220,
				h: 110,
				columns: ["season", "gp", "pts", "ast", "trb", "tpp"],
				rows: 5,
				career: true,
				color: look.ink,
				labelColor: look.soft,
				rule: `1px solid ${look.faint}`,
				font: look.body,
				size: 8.4,
			},
			{
				show: "ratings",
				x: 15,
				y: 273,
				w: 220,
				h: 40,
				ratings: ["spd", "drb", "pss", "tp", "oiq", "diq"],
				style: "bars",
				color: look.ink,
				labelColor: look.soft,
				labelBackground: look.faint,
				rule: accent,
				font: look.body,
				size: 7.5,
			},
			{
				show: "text",
				text: "Ovr {ovr} · Pot {pot}",
				x: 15,
				y: 326,
				w: 90,
				h: 12,
				color: look.soft,
				font: look.body,
				size: 7.5,
			},
			{
				show: "facts",
				x: 100,
				y: 326,
				w: 135,
				h: 12,
				color: look.soft,
				max: 1,
				font: look.body,
				size: 7.5,
				align: "right",
			},
			...look.over,
		],
	};
};

export const fonts = (...lists: CardFont[][]) => lists.flat();

// What is pressed into a design's face where he stands, drawn before him.
// (Saved darker than it is: tools/cards/relief.py, PRINT_OPACITY.)
export const pressed = (design: string): CardPiece => ({
	...rendered(`${design}/front-print`),
	opacity: 0.35,
});
