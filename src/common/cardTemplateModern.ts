import type { CardFont, CardPiece, CardTemplate } from "./cardTemplate.ts";
import {
	ARCHIVO,
	BARLOW,
	FRAUNCES,
	INTER,
	PLEX,
	rendered,
	SAIRA,
	tiled,
} from "./cardTemplateParts.ts";

// MORE OF THE GAME'S OWN CARD DESIGNS, for the seasons from 2019 on, so that
// one season's set does not look like the next (cardTemplateDefaults.ts
// says which season gets which). Original designs, like the first four: no
// brand names, no real set's layout.
//
// Nothing a design prints goes over a player's head (cardHead.ts): every
// front says where the head can be, and what is laid out around it.

// ------------------------------------------------------------------ backs
//
// The backs share one layout (his name, a line about him, five facts, the
// season in big numbers, his seasons, six ratings, a last line) and differ
// in their stock, lettering and how the name and the big numbers are set.

type BackLook = {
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
	// Laid over everything: the stock's grain and the light.
	over: CardPiece[];
};

const back = (look: BackLook): CardTemplate["back"] => {
	const align = look.centered ? ("center" as const) : ("left" as const);
	const onBand = look.band ? "teamInk" : look.ink;
	const underBand = look.band ? "teamInk" : look.soft;
	const accent = look.accent ?? "teamDark";
	return {
		background: look.paper,
		pieces: [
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

const fonts = (...lists: CardFont[][]) => lists.flat();

// What is pressed into a design's face where he stands, drawn before him.
// (Saved darker than it is: tools/cards/relief.py, PRINT_OPACITY.)
const pressed = (design: string): CardPiece => ({
	...rendered(`${design}/front-print`),
	opacity: 0.35,
});

// ------------------------------------------------------------------- Arch
//
// Matte cream stock and an arched window of the team's color. The arch is
// drawn round his head: the tallest hair stays inside it.

// The window: 202 wide under a half circle, so its top corners are round by
// half its width.
const ARCH_CLIP = "inset(0 round 101px 101px 0 0)";

const ARCH: CardTemplate = {
	id: "arch",
	name: "Arch",
	width: 250,
	height: 350,
	radius: 10,
	fonts: fonts(FRAUNCES, INTER),
	gloss: 0.25,
	front: {
		background: "#f1ece1",
		pieces: [
			tiled("paper", 100, 0.6),
			// A rim of the second color round the window.
			{
				show: "box",
				x: 21,
				y: 11,
				w: 208,
				h: 265,
				background: "tier(team1)",
				clip: "inset(0 round 104px 104px 0 0)",
			},
			{
				show: "box",
				x: 24,
				y: 14,
				w: 202,
				h: 262,
				background: "team0",
				clip: ARCH_CLIP,
			},
			// Lighter toward the top of the arch, behind his head.
			{
				show: "box",
				x: 24,
				y: 14,
				w: 202,
				h: 262,
				background:
					"radial-gradient(75% 55% at 50% 30%, rgba(255, 255, 255, 0.2), rgba(255, 255, 255, 0) 100%)",
				clip: ARCH_CLIP,
			},
			{ show: "foil", x: 24, y: 14, w: 202, h: 262, clip: ARCH_CLIP },
			// Lines pressed into the window inside its edge.
			pressed("arch"),
			// (172 wide, 258 tall: his hair starts 4 under the arch's top.)
			{ show: "picture", x: 24, y: 14, w: 202, h: 262, zoom: 0.8515 },
			// The sill he stands on.
			{
				show: "box",
				x: 16,
				y: 276,
				w: 218,
				h: 2.5,
				background: "tier(team1)",
			},
			// An award is named on a band across the sill, over his jersey.
			{
				show: "text",
				text: "{special}",
				x: 16,
				y: 270,
				w: 218,
				h: 13,
				background: "#22201c",
				color: "#f1ece1",
				font: "Card Inter",
				weight: 600,
				size: 7.6,
				upper: true,
				spacing: 1.5,
				align: "center",
				letters: 40,
			},
			// In the corners beside the arch.
			{
				show: "text",
				text: "{abbrev}",
				x: 11,
				y: 13,
				w: 40,
				h: 14,
				color: "#22201c",
				font: "Card Fraunces",
				weight: 800,
				size: 11.5,
				letters: 4,
			},
			{
				show: "text",
				text: "{serial}",
				x: 11,
				y: 29,
				w: 36,
				h: 13,
				radius: 2,
				background: "#22201c",
				color: "foil(#f1ece1)",
				font: "Card Inter",
				weight: 800,
				size: 7.4,
				align: "center",
				letters: 6,
			},
			{
				show: "text",
				text: "{season}",
				x: 199,
				y: 13,
				w: 40,
				h: 14,
				color: "#22201c",
				font: "Card Fraunces",
				weight: 800,
				size: 11.5,
				align: "right",
			},
			{
				show: "text",
				text: "{rc}",
				x: 217,
				y: 29,
				w: 22,
				h: 13,
				radius: 2,
				background: "#22201c",
				color: "#f1ece1",
				font: "Card Inter",
				weight: 800,
				size: 8,
				align: "center",
			},
			{
				show: "text",
				text: "{first}",
				x: 20,
				y: 287,
				w: 210,
				h: 11,
				color: "#6f685c",
				font: "Card Inter",
				weight: 600,
				size: 8.4,
				upper: true,
				spacing: 2.4,
				align: "center",
				letters: 22,
			},
			{
				show: "text",
				text: "{last}",
				x: 14,
				y: 297,
				w: 222,
				h: 29,
				color: "#22201c",
				font: "Card Fraunces",
				weight: 800,
				size: 26,
				align: "center",
				spacing: -0.3,
				letters: 13,
			},
			{
				show: "text",
				text: "{team}  ·  {posLong}",
				x: 20,
				y: 326,
				w: 210,
				h: 11,
				color: "#6f685c",
				font: "Card Inter",
				weight: 600,
				size: 7.6,
				upper: true,
				spacing: 1.6,
				align: "center",
				letters: 34,
			},
			{
				show: "box",
				x: 6,
				y: 6,
				w: 238,
				h: 338,
				radius: 6,
				border: "1px solid tier(#cfc7b7)",
			},
			// The window's gloss, its rim's bead and the sill.
			rendered("arch/front-light"),
		],
	},
	back: back({
		paper: "#f1ece1",
		ink: "#22201c",
		soft: "#7a7366",
		faint: "#ddd5c5",
		head: "Card Fraunces",
		headWeight: 800,
		body: "Card Inter",
		centered: true,
		numbers: "ruled",
		radius: 0,
		over: [tiled("paper", 100, 0.6), rendered("arch/back-light")],
	}),
};

// ---------------------------------------------------------------- Rafters
//
// His name down a banner hung from the top of the card, the way a team hangs
// one in the rafters, and him beside it against a plain backdrop.

// The banner, 48 wide, its foot cut to a swallowtail.
const BANNER_CLIP = "polygon(0 0, 100% 0, 100% 100%, 50% 92.5%, 0 100%)";

const RAFTERS: CardTemplate = {
	id: "rafters",
	name: "Rafters",
	width: 250,
	height: 350,
	radius: 10,
	fonts: BARLOW,
	gloss: 0.55,
	front: {
		background: "teamLight",
		pieces: [
			// A photographer's backdrop: lit behind him, falling off below.
			{
				show: "box",
				x: 0,
				y: 0,
				w: 250,
				h: 350,
				background:
					"radial-gradient(90% 70% at 62% 36%, rgba(255, 255, 255, 0.5), rgba(255, 255, 255, 0) 62%), linear-gradient(180deg, rgba(0, 0, 0, 0.04) 0%, rgba(0, 0, 0, 0.3) 100%)",
			},
			{ show: "foil", x: 0, y: 0, w: 250, h: 350 },
			// The banner's shadow on the backdrop, then the banner, a line of
			// the second color sewn inside its edge.
			{
				show: "box",
				x: 18,
				y: 0,
				w: 48,
				h: 295,
				background: "rgba(0, 0, 0, 0.22)",
				clip: BANNER_CLIP,
			},
			{
				show: "box",
				x: 14,
				y: 0,
				w: 48,
				h: 292,
				background: "team0",
				clip: BANNER_CLIP,
			},
			{
				show: "box",
				x: 17.5,
				y: 0,
				w: 41,
				h: 286.6,
				background: "team1",
				clip: BANNER_CLIP,
			},
			{
				show: "box",
				x: 18.8,
				y: 0,
				w: 38.4,
				h: 284.6,
				background: "team0",
				clip: BANNER_CLIP,
			},
			// (Read down the banner: the boxes are turned about their middles.)
			{
				show: "text",
				text: "{last}",
				x: -92,
				y: 119,
				w: 250,
				h: 30,
				rotate: 90,
				color: "teamInk",
				font: "Card Barlow Condensed",
				weight: 800,
				size: 30,
				upper: true,
				spacing: 0.6,
				letters: 15,
			},
			{
				show: "text",
				text: "{first}",
				x: -73.5,
				y: 128.5,
				w: 250,
				h: 11,
				rotate: 90,
				color: "teamInk",
				opacity: 0.85,
				font: "Card Barlow Condensed",
				weight: 500,
				size: 10,
				upper: true,
				spacing: 2.2,
				letters: 40,
			},
			// The cloth: its folds and its hem, over the lettering.
			pressed("rafters"),
			// (180 wide, 270 tall, clear of the banner; he stands on the band.)
			{ show: "picture", x: 62, y: 0, w: 188, h: 304, zoom: 0.9574 },
			{
				show: "box",
				x: 0,
				y: 304,
				w: 250,
				h: 46,
				background: "#15161a",
			},
			{
				show: "box",
				x: 0,
				y: 304,
				w: 250,
				h: 2,
				background: "tier(team0)",
			},
			// An award is named on a strip over his jersey, on the band's edge.
			{
				show: "text",
				text: "{special}",
				x: 0,
				y: 297.6,
				w: 250,
				h: 13,
				background: "tier(team1)",
				color: "team1Ink",
				font: "Card Barlow Condensed",
				weight: 700,
				size: 9.4,
				upper: true,
				spacing: 1.6,
				align: "center",
				letters: 42,
			},
			{
				show: "text",
				text: "{region} {team}",
				x: 14,
				y: 313,
				w: 170,
				h: 15,
				color: "#ffffff",
				font: "Card Barlow Condensed",
				weight: 700,
				size: 13.5,
				upper: true,
				spacing: 0.8,
				letters: 26,
			},
			{
				show: "text",
				text: "{posLong}  ·  {season}",
				x: 14,
				y: 327,
				w: 170,
				h: 11,
				color: "rgba(255, 255, 255, 0.7)",
				font: "Card Barlow Condensed",
				weight: 500,
				size: 9.5,
				upper: true,
				spacing: 1.4,
			},
			{
				show: "text",
				text: "{serial}",
				x: 176,
				y: 326,
				w: 60,
				h: 12,
				color: "foil(#ffffff)",
				font: "Card Barlow Condensed",
				weight: 700,
				size: 10.5,
				align: "right",
			},
			{
				show: "text",
				text: "{rc}",
				x: 210,
				y: 11,
				w: 28,
				h: 16,
				radius: 2,
				background: "#15161a",
				color: "#ffffff",
				font: "Card Barlow Condensed",
				weight: 800,
				size: 11.5,
				align: "center",
			},
			rendered("rafters/front-light"),
		],
	},
	back: back({
		paper: "#f4f4f1",
		ink: "#17181b",
		soft: "#6b6e72",
		faint: "#deded9",
		head: "Card Barlow Condensed",
		headWeight: 800,
		body: "Card Barlow Condensed",
		band: true,
		numbers: "outlined",
		radius: 2,
		over: [rendered("rafters/back-light")],
	}),
};

// ------------------------------------------------------------------- Disc
//
// White stock and one disc of the team's color - foil on a shiny version -
// with his head rising out of the top of it.

// The picture is cut to the disc below its middle and left whole above it:
// his shoulders end at the disc's edge, his hair is never cut. (The box is
// the disc's width; the disc's middle is 146 down the card.)
const DISC_CLIP = "path('M 0 0 H 228 V 135 A 114 114 0 0 1 0 135 Z')";

const DISC: CardTemplate = {
	id: "disc",
	name: "Disc",
	width: 250,
	height: 350,
	radius: 10,
	fonts: ARCHIVO,
	gloss: 0.7,
	front: {
		background: "#f6f6f3",
		pieces: [
			{
				show: "box",
				x: 7,
				y: 28,
				w: 236,
				h: 236,
				radius: 118,
				background: "tier(team1)",
			},
			{
				show: "box",
				x: 11,
				y: 32,
				w: 228,
				h: 228,
				radius: 114,
				background: "team0",
			},
			{
				show: "box",
				x: 11,
				y: 32,
				w: 228,
				h: 228,
				radius: 114,
				background:
					"radial-gradient(70% 70% at 38% 30%, rgba(255, 255, 255, 0.22), rgba(255, 255, 255, 0) 100%)",
			},
			{ show: "foil", x: 11, y: 32, w: 228, h: 228, radius: 114 },
			// The disc pressed in inside its ring, and the grooves round it.
			pressed("disc"),
			// (166 wide, 249 tall, standing on the foot of the disc.)
			{
				show: "picture",
				x: 11,
				y: 11,
				w: 228,
				h: 249,
				zoom: 0.728,
				clip: DISC_CLIP,
			},
			{
				show: "text",
				text: "{num}",
				x: 14,
				y: 11,
				w: 58,
				h: 30,
				color: "#141414",
				font: "Card Archivo",
				weight: 900,
				size: 30,
				spacing: -1.4,
				letters: 2,
			},
			{
				show: "text",
				text: "{rc}",
				x: 208,
				y: 14,
				w: 28,
				h: 16,
				radius: 8,
				background: "#141414",
				color: "#ffffff",
				font: "Card Archivo",
				weight: 800,
				size: 9.5,
				align: "center",
			},
			{
				show: "text",
				text: "{first}",
				x: 16,
				y: 271,
				w: 218,
				h: 12,
				color: "#141414",
				font: "Card Archivo",
				weight: 500,
				size: 10.5,
				letters: 30,
			},
			{
				show: "text",
				text: "{last}",
				x: 15,
				y: 282,
				w: 220,
				h: 32,
				color: "#141414",
				font: "Card Archivo",
				weight: 900,
				size: 31,
				upper: true,
				spacing: -1.2,
				letters: 8,
			},
			{
				show: "text",
				text: "{team}  ·  {pos}  ·  {season}",
				x: 16,
				y: 316,
				w: 160,
				h: 11,
				color: "#5c5d5c",
				font: "Card Archivo",
				weight: 600,
				size: 8,
				upper: true,
				spacing: 1.3,
				letters: 30,
			},
			{
				show: "text",
				text: "{serial}",
				x: 189,
				y: 314.5,
				w: 46,
				h: 14,
				radius: 7,
				background: "#141414",
				color: "foil(#ffffff)",
				font: "Card Archivo",
				weight: 800,
				size: 8.4,
				align: "center",
				letters: 6,
			},
			// An award is named in a band along the foot of the card.
			{
				show: "text",
				text: "{special}",
				x: 0,
				y: 333,
				w: 250,
				h: 17,
				background: "#141414",
				color: "#ffffff",
				font: "Card Archivo",
				weight: 700,
				size: 8,
				upper: true,
				spacing: 1.8,
				align: "center",
				letters: 38,
			},
			rendered("disc/front-light"),
		],
	},
	back: back({
		paper: "#f6f6f3",
		ink: "#141414",
		soft: "#666765",
		faint: "#e1e1dc",
		head: "Card Archivo",
		headWeight: 900,
		body: "Card Archivo",
		numbers: "filled",
		radius: 20,
		over: [rendered("disc/back-light")],
	}),
};

// ------------------------------------------------------------------- Mesh
//
// A jersey: mesh in the team's color, a striped panel down each side, and
// his name in block letters on a twill tag sewn across the bottom.

// A side panel, 20 wide: a broad stripe, a narrow one against it, a piping.
const PANEL =
	"linear-gradient(90deg, team1 0, team1 11px, team2 11px, team2 14px, transparent 14px, transparent 16.5px, team1 16.5px, team1 18.5px, transparent 18.5px)";

const MESH: CardTemplate = {
	id: "mesh",
	name: "Mesh",
	width: 250,
	height: 350,
	radius: 10,
	fonts: SAIRA,
	gloss: 0.3,
	front: {
		background: "team0",
		pieces: [
			{ show: "foil", x: 0, y: 0, w: 250, h: 350 },
			// The body's mesh.
			pressed("mesh"),
			{ show: "box", x: 0, y: 0, w: 20, h: 350, background: PANEL },
			{
				show: "box",
				x: 230,
				y: 0,
				w: 20,
				h: 350,
				background: PANEL,
				rotate: 180,
			},
			// (174 wide, 261 tall, between the panels, standing on the tag.)
			{ show: "picture", x: 20, y: 12, w: 210, h: 264, zoom: 0.8285 },
			// The tag.
			{
				show: "box",
				x: 14,
				y: 278,
				w: 222,
				h: 60,
				radius: 3,
				background: "#f3f0e8",
				shadow: "0 1px 2px rgba(0, 0, 0, 0.4)",
			},
			{
				show: "text",
				text: "{last}",
				x: 22,
				y: 282,
				w: 206,
				h: 34,
				color: "teamDark",
				font: "Card Saira Condensed",
				weight: 800,
				size: 31,
				upper: true,
				spacing: 1.5,
				align: "center",
				letters: 10,
			},
			{
				show: "box",
				x: 24,
				y: 317,
				w: 202,
				h: 1,
				background: "rgba(20, 20, 20, 0.2)",
			},
			{
				show: "text",
				text: "{first}",
				x: 24,
				y: 320,
				w: 76,
				h: 13,
				color: "#33322f",
				font: "Card Saira Condensed",
				weight: 800,
				size: 9.6,
				upper: true,
				spacing: 1.4,
				letters: 13,
			},
			{
				show: "text",
				text: "{team}  ·  {pos}  ·  {season}",
				x: 98,
				y: 320,
				w: 128,
				h: 13,
				color: "#5d5b56",
				font: "Card Saira Condensed",
				weight: 600,
				size: 8.8,
				upper: true,
				spacing: 1,
				align: "right",
				letters: 26,
			},
			// An award is named on a patch sewn over the tag's top edge, on
			// his jersey.
			{
				show: "text",
				text: "{special}",
				x: 14,
				y: 270,
				w: 222,
				h: 12,
				radius: 2,
				background: "tier(team1)",
				color: "team1Ink",
				font: "Card Saira Condensed",
				weight: 800,
				size: 8.4,
				upper: true,
				spacing: 1.6,
				align: "center",
				letters: 42,
			},
			// A numbered version's number, and a rookie's mark, on tags of
			// their own in the top corners.
			{
				show: "text",
				text: "{serial}",
				x: 26,
				y: 14,
				w: 40,
				h: 14,
				radius: 2,
				background: "#17181b",
				color: "foil(#f3f0e8)",
				font: "Card Saira Condensed",
				weight: 800,
				size: 9.6,
				align: "center",
			},
			{
				show: "text",
				text: "{rc}",
				x: 198,
				y: 14,
				w: 26,
				h: 14,
				radius: 2,
				background: "#17181b",
				color: "#f3f0e8",
				font: "Card Saira Condensed",
				weight: 800,
				size: 9.6,
				align: "center",
			},
			// The panels' ribbing, the seams, the tag's twill and stitching.
			rendered("mesh/front-light"),
		],
	},
	back: back({
		paper: "#f3f0e8",
		ink: "#191919",
		soft: "#6d6a63",
		faint: "#dfdbd0",
		head: "Card Saira Condensed",
		headWeight: 800,
		body: "Card Saira Condensed",
		band: true,
		centered: true,
		numbers: "outlined",
		radius: 3,
		over: [tiled("twill", 50, 0.5), rendered("mesh/back-light")],
	}),
};

// ------------------------------------------------------------------ Slate
//
// Dark slate with a grid drawn on it, him in a window with two corners cut,
// and the season's numbers on the front.

// The window, 226 by 262, its top left and bottom right corners cut 14 back.
const SLATE_CLIP =
	"polygon(6.2% 0, 100% 0, 100% 94.66%, 93.8% 100%, 0 100%, 0 5.34%)";
const SLATE_GRID =
	"repeating-linear-gradient(0deg, rgba(255, 255, 255, 0.05) 0, rgba(255, 255, 255, 0.05) 0.5px, transparent 0.5px, transparent 10px), repeating-linear-gradient(90deg, rgba(255, 255, 255, 0.05) 0, rgba(255, 255, 255, 0.05) 0.5px, transparent 0.5px, transparent 10px)";

const SLATE: CardTemplate = {
	id: "slate",
	name: "Slate",
	width: 250,
	height: 350,
	radius: 10,
	fonts: PLEX,
	gloss: 0.35,
	front: {
		background: "#1e242c",
		pieces: [
			{ show: "box", x: 0, y: 0, w: 250, h: 350, background: SLATE_GRID },
			{
				show: "box",
				x: 10.5,
				y: 10.5,
				w: 229,
				h: 265,
				background: "tier(team1)",
				clip: SLATE_CLIP,
			},
			{
				show: "box",
				x: 12,
				y: 12,
				w: 226,
				h: 262,
				background: "team0",
				clip: SLATE_CLIP,
			},
			{
				show: "box",
				x: 12,
				y: 12,
				w: 226,
				h: 262,
				background:
					"linear-gradient(180deg, rgba(255, 255, 255, 0.16) 0%, rgba(255, 255, 255, 0) 45%, rgba(0, 0, 0, 0.22) 100%)",
				clip: SLATE_CLIP,
			},
			{ show: "foil", x: 12, y: 12, w: 226, h: 262, clip: SLATE_CLIP },
			// The grid's crossings marked in the window.
			pressed("slate"),
			// (172 wide, 258 tall, in the window.)
			{ show: "picture", x: 12, y: 12, w: 226, h: 262, zoom: 0.7611 },
			{
				show: "text",
				text: "No. {num}",
				x: 26,
				y: 18,
				w: 42,
				h: 15,
				background: "#1e242c",
				color: "#ffffff",
				font: "Card Plex Condensed",
				weight: 600,
				size: 8.5,
				upper: true,
				spacing: 1.2,
				align: "center",
			},
			{
				show: "text",
				text: "{rc}",
				x: 206,
				y: 18,
				w: 26,
				h: 15,
				background: "#1e242c",
				color: "#ffffff",
				font: "Card Plex Condensed",
				weight: 700,
				size: 9.5,
				align: "center",
			},
			// An award is named on a strip along the window's foot, over his
			// jersey.
			{
				show: "text",
				text: "{special}",
				x: 12,
				y: 268,
				w: 212,
				h: 12.5,
				background: "tier(team1)",
				color: "team1Ink",
				font: "Card Plex Condensed",
				weight: 700,
				size: 8.2,
				upper: true,
				spacing: 1.6,
				align: "center",
				letters: 40,
			},
			{
				show: "text",
				text: "{first}",
				x: 13,
				y: 283,
				w: 128,
				h: 11,
				color: "rgba(255, 255, 255, 0.72)",
				font: "Card Plex Condensed",
				weight: 500,
				size: 9,
				upper: true,
				spacing: 1.8,
				letters: 18,
			},
			{
				show: "text",
				text: "{last}",
				x: 13,
				y: 293,
				w: 130,
				h: 26,
				color: "#ffffff",
				font: "Card Plex Condensed",
				weight: 700,
				size: 24,
				upper: true,
				spacing: 0.2,
				letters: 9,
			},
			{
				show: "line",
				x: 148,
				y: 285,
				w: 90,
				h: 33,
				background: "rgba(255, 255, 255, 0.07)",
				columns: ["pts", "trb", "ast"],
				color: "#ffffff",
				labelColor: "teamLight",
				font: "Card Plex Condensed",
				weight: 700,
				size: 13,
			},
			{
				show: "text",
				text: "{team}  ·  {pos}  ·  {season}",
				x: 13,
				y: 324,
				w: 160,
				h: 11,
				color: "rgba(255, 255, 255, 0.62)",
				font: "Card Plex Condensed",
				weight: 500,
				size: 8.4,
				upper: true,
				spacing: 1.4,
				letters: 30,
			},
			{
				show: "text",
				text: "{serial}",
				x: 178,
				y: 324,
				w: 60,
				h: 11,
				color: "foil(#ffffff)",
				font: "Card Plex Condensed",
				weight: 700,
				size: 9,
				align: "right",
			},
			rendered("slate/front-light"),
		],
	},
	// Dark stock on the back too, with the front's grid.
	back: back({
		paper: "#1e242c",
		ink: "#eef1f4",
		soft: "#98a1ab",
		faint: "#343c47",
		head: "Card Plex Condensed",
		headWeight: 700,
		body: "Card Plex Condensed",
		numbers: "filled",
		radius: 0,
		accent: "#dfe4ea",
		fill: "rgba(255, 255, 255, 0.07)",
		fillLabel: "teamLight",
		over: [
			{ show: "box", x: 0, y: 0, w: 250, h: 350, background: SLATE_GRID },
			rendered("slate/back-light"),
		],
	}),
};

// In the order their seasons come round (cardTemplateDefaults.ts): a card
// in the team's colors, then one on plain stock, and the dark one last.
export const MODERN_CARD_TEMPLATES: CardTemplate[] = [
	RAFTERS,
	ARCH,
	MESH,
	DISC,
	SLATE,
];
