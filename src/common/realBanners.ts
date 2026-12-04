import * as z from "zod";

// A TEAM'S BANNERS' STYLE, FROM REAL TEAM INFO: how the banners in its
// arena's rafters look - their shape and cloth, colors, lettering, the logo
// or trophy on them, how many to a banner - one style for each kind it hangs
// (its titles, conference titles, division titles, numbers retired). What
// they say comes from the league: the titles it has won, the numbers it has
// retired, as the league has them (see takeArenaLooks in
// worker/core/game/replayLooks.ts). Listed in a team's entry, or under a
// season of it, as "banners" (a season's style holds until the next one
// listed: a team that redid its banners lists the new style from the season
// it hung them); put on as its jerseys and court are (see realTeamLooks).
// A team with none hangs the game's own banners, its titles and retired
// numbers.
//
// Each banner is drawn in units: 100 across, its height its shape's aspect
// times that, (0, 0) its top left corner - the top BANNER_SLEEVE units the
// sleeve its pole goes through.
//
//   "banners": {
//     "title": {
//       "shape": "rect", "field": "#ffffff",
//       "edges": [{ "color": "c0", "w": 4 }],
//       "rows": [
//         { "t": "text", "text": "{region}", "y": 22, "size": 15, "font": "oswald", "color": "c0", "upper": true },
//         { "t": "logo", "y": 34, "h": 40 },
//         { "t": "text", "text": "{year} World Champions", "y": 92, "size": 13, "upper": true }
//       ]
//     },
//     "retired": { ... },
//     "order": ["title", "retired"]
//   }
//
// Colors ("ink"): "#rrggbb", or the team's own - "c0", "c1", "c2" as it was
// the season on the banner (a title's season, a number's last with it),
// "n0", "n1", "n2" as it is now.
//
// What a text says: words, and these filled in for the banner -
//   {year} the season (2008), {yearFrom} the year it began (2007),
//   {yearShort} {yearFromShort} the same in two figures (08, 07),
//   {season} 2007-08, {seasonShort} 07-08,
//   {seasonLong} 2007-2008,
//   {region} {team} {abbrev} the team as named that season,
//   {conf} {div} its conference's and division's names that season,
//   {number} {name} {first} {last} {tenure} (1997-2016) {tenureShort}
//   (1997-16) {text} for a retired number (who for, from the league),
//   {hof} "Hall of Fame" when he's in it,
//   {years} {seasons} every season on a banner that holds several,
//   {count} how many it holds.
// On a banner that holds several (`per`), an "each" row is drawn for each
// of them, `dx`/`dy` apart (`cols` across); words elsewhere on it read the
// first's.

export const BANNER_SLEEVE = 6;

// The shapes a banner is cut in, each built as cloth in Blender (see
// tools/court3d-arena/banners.py): how tall to how wide, and how wide it
// hangs (feet).
export const BANNER_SHAPES = {
	// The game's own: a notched tail.
	notch: { aspect: 231 / 164, ft: 6 },
	rect: { aspect: 1.5, ft: 6 },
	panel: { aspect: 1.8, ft: 6 },
	standard: { aspect: 1.7, ft: 6 },
	short: { aspect: 1.35, ft: 6 },
	tall: { aspect: 2, ft: 6 },
	long: { aspect: 2.6, ft: 6 },
	square: { aspect: 1.12, ft: 6 },
	wide: { aspect: 0.62, ft: 11 },
	// Pointed at the foot.
	point: { aspect: 1.75, ft: 6 },
	pointLong: { aspect: 2.1, ft: 6 },
	// Shallowly pointed at the foot: short, and long.
	shield: { aspect: 1.72, ft: 6 },
	shieldLong: { aspect: 2.08, ft: 6 },
	// A swallowtail.
	swallow: { aspect: 2.5, ft: 5.5 },
	// A jersey, hung by its straps: short, and long.
	jersey: { aspect: 1.3, ft: 6 },
	jerseyLong: { aspect: 1.9, ft: 6 },
	// Square shouldered, the neck scooped out of its top.
	tank: { aspect: 1.75, ft: 6 },
} as const;
export type BannerShape = keyof typeof BANNER_SHAPES;
export const BANNER_SHAPE_KEYS = Object.keys(BANNER_SHAPES) as BannerShape[];

// A shape's outline, in its units (see above): the cloth's edge.
export const bannerOutline = (shape: BannerShape): [number, number][] => {
	const H = 100 * BANNER_SHAPES[shape].aspect;
	switch (shape) {
		case "notch":
			// (The game's banner, ChampionshipBanner, in its own units: the
			// sleeve 9..173 across, the field 12..170 down to 222.9 at its
			// sides and 247 at the point.)
			return (
				[
					[9, 16],
					[173, 16],
					[173, 32],
					[170, 32],
					[170, 222.9],
					[91, 247],
					[12, 222.9],
					[12, 32],
					[9, 32],
				] as [number, number][]
			).map(([x, y]) => [((x - 9) * 100) / 164, ((y - 16) * 100) / 164]);
		case "point":
		case "pointLong":
			return [
				[0, 0],
				[100, 0],
				[100, H - 32],
				[50, H],
				[0, H - 32],
			];
		case "shield":
		case "shieldLong":
			return [
				[0, 0],
				[100, 0],
				[100, H - 19],
				[50, H],
				[0, H - 19],
			];
		case "swallow":
			return [
				[0, 0],
				[100, 0],
				[100, H],
				[50, H - 30],
				[0, H],
			];
		case "tank": {
			const pts: [number, number][] = [
				[0, 0],
				[30, 0],
			];
			for (let k = 1; k < 12; k++) {
				const a = Math.PI - (Math.PI * k) / 12;
				pts.push([50 + 20 * Math.cos(a), 18 * Math.sin(a)]);
			}
			pts.push([70, 0], [100, 0], [100, H], [0, H]);
			return pts;
		}
		case "jersey":
		case "jerseyLong": {
			// A tank top: its straps, the neck scooped between them, the arm
			// holes down to its sides.
			const pts: [number, number][] = [];
			const arc = (
				cx: number,
				cy: number,
				rx: number,
				ry: number,
				a0: number,
				a1: number,
			) => {
				for (let k = 0; k <= 8; k++) {
					const a = a0 + ((a1 - a0) * k) / 8;
					pts.push([cx + rx * Math.cos(a), cy + ry * Math.sin(a)]);
				}
			};
			pts.push([20, 0], [34, 0]);
			arc(50, 0, 16, 20, Math.PI, 0);
			pts.push([66, 0], [80, 0]);
			// (Its arm holes cut deeper on a long one.)
			const arm = shape === "jerseyLong" ? 46 : 34;
			arc(100, 0, 20, arm, Math.PI, Math.PI / 2);
			pts.push([100, H], [0, H]);
			arc(0, 0, 20, arm, Math.PI / 2, 0);
			return pts;
		}
		default:
			return [
				[0, 0],
				[100, 0],
				[100, H],
				[0, H],
			];
	}
};

// The lettering a style can use (each in public/fonts): its family and the
// file for each weight.
export const BANNER_FONTS = {
	arial: { family: "Arial, Helvetica, sans-serif" },
	impact: { family: "Impact, 'Arial Narrow', sans-serif" },
	oswald: {
		family: "BannerOswald",
		src: "/fonts/cards/oswald-latin-wght-normal.woff2",
		weight: "200 700",
	},
	saira: {
		family: "BannerSaira",
		src: "/fonts/cards/saira-condensed-latin-800-normal.woff2",
		weight: "800",
	},
	sairaX: {
		family: "BannerSairaX",
		src: "/fonts/saira-extra-condensed/saira-extra-condensed-latin-700-normal.woff2",
		weight: "700",
	},
	barlow: {
		family: "BannerBarlow",
		src: "/fonts/cards/barlow-condensed-latin-800-normal.woff2",
		weight: "800",
	},
	playfair: {
		family: "BannerPlayfair",
		src: "/fonts/cards/playfair-display-latin-wght-normal.woff2",
		weight: "400 900",
	},
	fraunces: {
		family: "BannerFraunces",
		src: "/fonts/cards/fraunces-latin-wght-normal.woff2",
		weight: "100 900",
	},
	cinzel: {
		family: "BannerCinzel",
		src: "/fonts/cards/cinzel-latin-wght-normal.woff2",
		weight: "400 900",
	},
	archivo: {
		family: "BannerArchivo",
		src: "/fonts/cards/archivo-latin-wght-normal.woff2",
		weight: "100 900",
	},
	inter: {
		family: "BannerInter",
		src: "/fonts/cards/inter-latin-wght-normal.woff2",
		weight: "100 900",
	},
	// (In public/fonts/banners, each under its own license there.)
	robotoC: {
		family: "BannerRobotoC",
		src: "/fonts/banners/roboto-condensed-latin-700-normal.woff2",
		weight: "700",
	},
	robotoSlab: {
		family: "BannerRobotoSlab",
		src: "/fonts/banners/roboto-slab-latin-800-normal.woff2",
		weight: "800",
	},
	spartan: {
		family: "BannerSpartan",
		src: "/fonts/banners/league-spartan-latin-800-normal.woff2",
		weight: "800",
	},
	gothic: {
		family: "BannerGothic",
		src: "/fonts/banners/league-gothic-latin-400-normal.woff2",
		weight: "400",
	},
	russo: {
		family: "BannerRusso",
		src: "/fonts/banners/russo-one-latin-400-normal.woff2",
		weight: "400",
	},
} as const;
export type BannerFont = keyof typeof BANNER_FONTS;

export const BANNER_KINDS = ["title", "conf", "div", "retired"] as const;
export type BannerKind = (typeof BANNER_KINDS)[number];

export type BannerRow =
	| {
			t: "text";
			text: string;
			y: number;
			size: number;
			x?: number;
			// The most it may run across (units), squeezed to fit - or, with
			// `fit`, just how far it runs, squeezed or stretched to.
			w?: number;
			fit?: boolean;
			// Drawn this much wider (or narrower) than the font's own.
			stretch?: number;
			font?: BannerFont;
			weight?: number;
			color?: string;
			stroke?: string;
			strokeW?: number;
			upper?: boolean;
			italic?: boolean;
			align?: "center" | "left" | "right";
			// Turned (degrees): words up a side.
			rot?: number;
			// Bent round a circle this big (radius, units) under it - over it
			// if less than 0: a name arched over a number.
			arc?: number;
			// Extra room between letters (units).
			spacing?: number;
			// {years} and {seasons}: what goes between them (two spaces), and
			// a new line every so many.
			join?: string;
			perLine?: number;
			// Its letters' ink centered on y (not the type's line).
			inked?: boolean;
	  }
	| {
			t: "logo";
			y: number;
			h: number;
			x?: number;
			w?: number;
			now?: boolean;
			// All in this one color (its shape alone).
			tint?: string;
	  }
	| { t: "trophy"; y: number; h: number; x?: number }
	// A ball drawn as an emblem: its seams in `band`'s color, or - given a
	// band - a band across its middle (for words on it) and the seams above
	// and below.
	| {
			t: "ball";
			y: number;
			h: number;
			x?: number;
			color: string;
			seams: string;
			band?: boolean;
	  }
	| {
			t: "box";
			x: number;
			y: number;
			w: number;
			h: number;
			color?: string;
			line?: string;
			lineW?: number;
			r?: number;
	  }
	// Who played for it that season (a title's), round its edge `inset` in
	// from it: along the top, down the right, along the bottom and up the
	// left, `sep` between them.
	| {
			t: "names";
			inset: number;
			size: number;
			font?: BannerFont;
			weight?: number;
			color?: string;
			sep?: string;
			upper?: boolean;
	  }
	// A shape drawn as an SVG path says (in units), filled and/or lined: a
	// jersey's trim, a swoosh of color.
	| {
			t: "path";
			d: string;
			color?: string;
			line?: string;
			lineW?: number;
	  }
	// A shape of straight sides through these points (units), filled and/or
	// lined.
	| {
			t: "poly";
			pts: [number, number][];
			color?: string;
			line?: string;
			lineW?: number;
	  }
	| {
			t: "stars";
			x: number;
			y: number;
			n: number;
			size: number;
			gap: number;
			color: string;
			across?: boolean;
			// Round a circle this big across instead, from its top (x, y its
			// middle).
			ring?: number;
	  }
	| {
			t: "jersey";
			x: number;
			y: number;
			w: number;
			h: number;
			color: string;
			trim?: string;
			stripes?: string;
	  }
	| {
			t: "each";
			x?: number;
			y: number;
			dx?: number;
			dy?: number;
			cols?: number;
			rows: BannerRow[];
	  };

export type BannerStyle = {
	shape: BannerShape;
	// Its size, of the shape's (a big banner, a small one).
	scale?: number;
	field: string;
	// Lines round its edge, the outermost first.
	edges?: { color: string; w: number }[];
	// Thin stripes down its field (a pinstriped one).
	pinstripes?: string;
	// Its back's color (its field's if not).
	back?: string;
	// How many to a banner (a dynasty's titles, a grid of numbers): 1 if not.
	per?: number;
	rows: BannerRow[];
};

export type BannerSet = Partial<Record<BannerKind, BannerStyle>> & {
	// The order they hang in, along the rafters (the kinds styled, in
	// BANNER_KINDS' order, if not).
	order?: BannerKind[];
	// Only what was won, and numbers retired, from this season on (a team
	// that moved, which left the old town's banners behind).
	from?: number;
};

const INK = /^(?:#[\dA-Fa-f]{6}|[cn][0-2])$/;
const ink = z.string().regex(INK, {
	message: 'A color is "#rrggbb", or c0/c1/c2 or n0/n1/n2 (the team\'s).',
});
const num = (lo: number, hi: number) => z.number().min(lo).max(hi);
const font = z.enum(Object.keys(BANNER_FONTS) as [BannerFont, ...BannerFont[]]);

const rowSchema: z.ZodType<BannerRow> = z.lazy(() =>
	z.discriminatedUnion("t", [
		z.strictObject({
			t: z.literal("text"),
			text: z.string().max(200),
			y: num(-50, 400),
			size: num(1, 120),
			x: num(-50, 150).exactOptional(),
			w: num(1, 200).exactOptional(),
			fit: z.boolean().exactOptional(),
			stretch: num(0.3, 3).exactOptional(),
			font: font.exactOptional(),
			weight: num(100, 900).exactOptional(),
			color: ink.exactOptional(),
			stroke: ink.exactOptional(),
			strokeW: num(0, 20).exactOptional(),
			upper: z.boolean().exactOptional(),
			italic: z.boolean().exactOptional(),
			align: z.enum(["center", "left", "right"]).exactOptional(),
			rot: num(-360, 360).exactOptional(),
			arc: num(-2000, 2000).exactOptional(),
			spacing: num(-5, 20).exactOptional(),
			join: z.string().max(8).exactOptional(),
			perLine: z.number().int().min(1).max(20).exactOptional(),
			inked: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("logo"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
			w: num(1, 200).exactOptional(),
			now: z.boolean().exactOptional(),
			tint: ink.exactOptional(),
		}),
		z.strictObject({
			t: z.literal("trophy"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("ball"),
			y: num(-50, 400),
			h: num(1, 400),
			x: num(-50, 150).exactOptional(),
			color: ink,
			seams: ink,
			band: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("box"),
			x: num(-50, 150),
			y: num(-50, 400),
			w: num(0, 200),
			h: num(0, 400),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
			r: num(0, 100).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("names"),
			inset: num(0, 50),
			size: num(1, 40),
			font: font.exactOptional(),
			weight: num(100, 900).exactOptional(),
			color: ink.exactOptional(),
			sep: z.string().max(10).exactOptional(),
			upper: z.boolean().exactOptional(),
		}),
		z.strictObject({
			t: z.literal("path"),
			d: z
				.string()
				.max(4000)
				.regex(/^[\d\s,.ACHLMQSTVZachlmqstvz-]+$/),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("poly"),
			pts: z
				.array(z.tuple([num(-50, 150), num(-50, 400)]))
				.min(3)
				.max(40),
			color: ink.exactOptional(),
			line: ink.exactOptional(),
			lineW: num(0, 20).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("stars"),
			x: num(-50, 150),
			y: num(-50, 400),
			n: z.number().int().min(1).max(20),
			size: num(1, 50),
			gap: num(0, 100),
			color: ink,
			across: z.boolean().exactOptional(),
			ring: num(1, 100).exactOptional(),
		}),
		z.strictObject({
			t: z.literal("jersey"),
			x: num(-50, 150),
			y: num(-50, 400),
			w: num(1, 200),
			h: num(1, 400),
			color: ink,
			trim: ink.exactOptional(),
			stripes: ink.exactOptional(),
		}),
		z.strictObject({
			t: z.literal("each"),
			x: num(-50, 150).exactOptional(),
			y: num(-50, 400),
			dx: num(-200, 200).exactOptional(),
			dy: num(-400, 400).exactOptional(),
			cols: z.number().int().min(1).max(10).exactOptional(),
			rows: z.array(rowSchema).max(20),
		}),
	]),
) as z.ZodType<BannerRow>;

const styleSchema = z.strictObject({
	shape: z.enum(BANNER_SHAPE_KEYS as [BannerShape, ...BannerShape[]]),
	scale: num(0.3, 3).exactOptional(),
	field: ink,
	edges: z
		.array(z.strictObject({ color: ink, w: num(0, 30) }))
		.max(6)
		.exactOptional(),
	pinstripes: ink.exactOptional(),
	back: ink.exactOptional(),
	per: z.number().int().min(1).max(60).exactOptional(),
	rows: z.array(rowSchema).max(30),
});

export const realBannersSchema = z.strictObject({
	title: styleSchema.exactOptional(),
	conf: styleSchema.exactOptional(),
	div: styleSchema.exactOptional(),
	retired: styleSchema.exactOptional(),
	order: z.array(z.enum(BANNER_KINDS)).max(8).exactOptional(),
	from: z.number().int().exactOptional(),
}) as z.ZodType<BannerSet>;

// Whether a set lists who played for a title (see BannerRow's "names").
const hasNames = (rows: BannerRow[]): boolean =>
	rows.some((r) => r.t === "names" || (r.t === "each" && hasNames(r.rows)));
export const bannersWantNames = (set: BannerSet | undefined) =>
	!!set &&
	(["title", "conf", "div"] as const).some(
		(k) => set[k] !== undefined && hasNames(set[k].rows),
	);

// The kinds a set hangs, in the order they hang.
export const bannerOrder = (set: BannerSet): BannerKind[] => {
	const styled = BANNER_KINDS.filter((k) => set[k] !== undefined);
	const order = (set.order ?? []).filter(
		(k, i, all) => set[k] !== undefined && all.indexOf(k) === i,
	);
	return [...order, ...styled.filter((k) => !order.includes(k))];
};
