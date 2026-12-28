import type {
	LeadInBarPiece,
	LeadInBarStyle,
	LeadInBars,
	LeadInCardSkin,
	LeadInMotion,
	LeadInOpen,
} from "./types.ts";

// A NETWORK'S LEAD-IN BARS (see LeadInBars), checked as a file brings them -
// and their pictures, as a score bug's are kept (see mapScoreBugURLs).

const BARS = [
	"matchup",
	"matchupTitled",
	"starters",
	"startersAway",
	"startersHome",
	"lineups",
	"wipe",
	"name",
	"star",
] as const;
const OPEN_PARTS = ["title", "hold"] as const;
const SHOWS = new Set(["box", "image", "logo", "text", "head", "portrait"]);
const STYLE_KEYS = new Set([
	"width",
	"height",
	"span",
	"place",
	"bottom",
	"background",
	"image",
	"shadow",
	"font",
	"fonts",
	"teamColors",
	"pieces",
	"out",
	"ms",
]);
const PIECE_NUMBERS = new Set([
	"x",
	"y",
	"w",
	"h",
	"slot",
	"size",
	"weight",
	"spacing",
	"sub",
	"subWeight",
	"subRaise",
	"subGap",
	"squeeze",
	"opacity",
	"blur",
	"headSpan",
	"headChin",
	"inkLine",
	"turn",
]);
const PIECE_STRINGS = new Set([
	"text",
	"needs",
	"color",
	"background",
	"font",
	"shadow",
	"subFont",
	"subColor",
	"border",
	"clip",
	"blend",
	"image",
	"together",
	"ink",
]);
const PIECE_BOOLEANS = new Set(["italic", "upper", "flip", "bleeds"]);
const MOVE_NUMBERS = new Set([
	"t",
	"x",
	"y",
	"opacity",
	"scale",
	"scaleX",
	"scaleY",
	"turn",
	"tilt",
	"swing",
]);
// (A title up at least so long, and at most: the arena is behind it.)
const MS_LEAST = 600;
const MS_MOST = 8000;
const MAX_PIECES = 160;
const MAX_MOVES = 16;
const MAX_FONTS = 6;
const MAX_TEAM_COLORS = 1000;
// (A move no later than this into the bar's coming in or going out, ms.)
const MAX_T = 10_000;

// A starter's place on the floor in full, as the graphics that write it out
// have it: a guard's, a forward's or a center's - by the first of the two for
// one who plays both ("GF").
const PLACES: Record<string, string> = {
	G: "Guard",
	F: "Forward",
	C: "Center",
};
export const placeWord = (pos: string | undefined): string =>
	PLACES[/^[PS]?([CFG])/.exec(pos ?? "")?.[1] ?? ""] ?? "";

const isNumber = (v: unknown): v is number =>
	typeof v === "number" && Number.isFinite(v);
const isObject = (v: unknown): v is Record<string, unknown> =>
	typeof v === "object" && v !== null && !Array.isArray(v);

const parseMotion = (raw: unknown, at: string): LeadInMotion | string => {
	if (!isObject(raw)) {
		return `${at} should be { "moves": [...] }.`;
	}
	for (const key of Object.keys(raw)) {
		if (key !== "moves" && key !== "origin" && key !== "inside") {
			return `${at}: unknown field "${key}".`;
		}
	}
	if (raw.origin !== undefined && typeof raw.origin !== "string") {
		return `${at}: "origin" should be text.`;
	}
	if (raw.inside !== undefined && typeof raw.inside !== "boolean") {
		return `${at}: "inside" should be true or false.`;
	}
	if (
		!Array.isArray(raw.moves) ||
		raw.moves.length < 1 ||
		raw.moves.length > MAX_MOVES
	) {
		return `${at}: "moves" should be a list of 1 to ${MAX_MOVES}.`;
	}
	let last = -Infinity;
	for (const [i, m] of raw.moves.entries()) {
		if (!isObject(m)) {
			return `${at}: move ${i + 1} should be an object.`;
		}
		for (const [k, v] of Object.entries(m)) {
			if (MOVE_NUMBERS.has(k)) {
				if (!isNumber(v)) {
					return `${at}: move ${i + 1} "${k}" should be a number.`;
				}
			} else if (k === "ease") {
				if (typeof v !== "string") {
					return `${at}: move ${i + 1} "ease" should be text.`;
				}
			} else {
				return `${at}: move ${i + 1}: unknown field "${k}".`;
			}
		}
		const t = m.t;
		if (!isNumber(t) || t < 0 || t > MAX_T || t < last) {
			return `${at}: move ${i + 1} "t" should be ms (0 to ${MAX_T}), in order.`;
		}
		last = t;
	}
	return raw as unknown as LeadInMotion;
};

// (A piece's look while its man is called out: an error, or none.)
const CALLED_NUMBERS = new Set(["opacity", "scale"]);
const CALLED_STRINGS = new Set(["color", "background", "shadow", "border"]);
const parseCalled = (raw: unknown, at: string): string | undefined => {
	if (!isObject(raw)) {
		return `${at} should be an object.`;
	}
	for (const [k, v] of Object.entries(raw)) {
		if (CALLED_NUMBERS.has(k)) {
			if (!isNumber(v) || v < 0) {
				return `${at}: "${k}" should be a number, 0 or more.`;
			}
		} else if (CALLED_STRINGS.has(k)) {
			if (typeof v !== "string") {
				return `${at}: "${k}" should be text.`;
			}
		} else {
			return `${at}: unknown field "${k}".`;
		}
	}
	return undefined;
};

export const parseLeadInBar = (raw: unknown): LeadInBarStyle | string => {
	if (!isObject(raw)) {
		return "Expected a JSON object.";
	}
	for (const key of Object.keys(raw)) {
		if (!STYLE_KEYS.has(key)) {
			return `Unknown field "${key}".`;
		}
	}
	if (
		!isNumber(raw.width) ||
		raw.width <= 0 ||
		!isNumber(raw.height) ||
		raw.height <= 0
	) {
		return `"width" and "height" should be positive numbers.`;
	}
	if (
		raw.span !== undefined &&
		(!isNumber(raw.span) || raw.span <= 0 || raw.span > 1)
	) {
		return `"span" should be a share of the picture's width, up to 1.`;
	}
	if (
		raw.place !== undefined &&
		raw.place !== "center" &&
		raw.place !== "left" &&
		raw.place !== "right"
	) {
		return `"place" should be "center", "left" or "right".`;
	}
	if (raw.bottom !== undefined && !isNumber(raw.bottom)) {
		return `"bottom" should be a number.`;
	}
	for (const key of ["background", "image", "shadow", "font"]) {
		if (raw[key] !== undefined && typeof raw[key] !== "string") {
			return `"${key}" should be text.`;
		}
	}
	if (raw.fonts !== undefined) {
		if (!Array.isArray(raw.fonts) || raw.fonts.length > MAX_FONTS) {
			return `"fonts" should be a list (at most ${MAX_FONTS}).`;
		}
		for (const [i, f] of raw.fonts.entries()) {
			if (
				!isObject(f) ||
				typeof f.name !== "string" ||
				!f.name.trim() ||
				typeof f.src !== "string" ||
				Object.keys(f).some((k) => k !== "name" && k !== "src")
			) {
				return `font ${i + 1} should be { "name": ..., "src": ... }.`;
			}
		}
	}
	if (raw.teamColors !== undefined) {
		const teams = raw.teamColors;
		if (!isObject(teams) || Object.keys(teams).length > MAX_TEAM_COLORS) {
			return `"teamColors" should be an object of abbreviations (at most ${MAX_TEAM_COLORS}).`;
		}
		for (const [abbrev, colors] of Object.entries(teams)) {
			if (
				!Array.isArray(colors) ||
				colors.length < 1 ||
				colors.length > 4 ||
				colors.some((c) => typeof c !== "string")
			) {
				return `"teamColors" ${abbrev} should be a list of 1 to 4 colors.`;
			}
		}
	}
	if (
		raw.ms !== undefined &&
		(!isNumber(raw.ms) || raw.ms < MS_LEAST || raw.ms > MS_MOST)
	) {
		return `"ms" should be ${MS_LEAST} to ${MS_MOST}.`;
	}
	if (raw.out !== undefined) {
		const out = parseMotion(raw.out, `"out"`);
		if (typeof out === "string") {
			return out;
		}
	}
	if (!Array.isArray(raw.pieces) || raw.pieces.length > MAX_PIECES) {
		return `"pieces" should be a list (at most ${MAX_PIECES}).`;
	}
	for (const [i, p] of raw.pieces.entries()) {
		const at = `piece ${i + 1}`;
		if (!isObject(p)) {
			return `${at} should be an object.`;
		}
		if (typeof p.show !== "string" || !SHOWS.has(p.show)) {
			return `${at}: "show" should be one of ${[...SHOWS].join(", ")}.`;
		}
		for (const [k, v] of Object.entries(p)) {
			if (k === "show") {
				continue;
			}
			if (PIECE_NUMBERS.has(k)) {
				if (!isNumber(v)) {
					return `${at}: "${k}" should be a number.`;
				}
			} else if (PIECE_STRINGS.has(k)) {
				if (typeof v !== "string") {
					return `${at}: "${k}" should be text.`;
				}
			} else if (PIECE_BOOLEANS.has(k)) {
				if (typeof v !== "boolean") {
					return `${at}: "${k}" should be true or false.`;
				}
			} else if (k === "radius") {
				// (A number, or each corner's, as CSS writes it.)
				if (!isNumber(v) && typeof v !== "string") {
					return `${at}: "radius" should be a number or text.`;
				}
			} else if (k === "align") {
				if (v !== "left" && v !== "center" && v !== "right") {
					return `${at}: "align" should be "left", "center" or "right".`;
				}
			} else if (k === "side") {
				if (v !== "away" && v !== "home") {
					return `${at}: "side" should be "away" or "home".`;
				}
			} else if (k === "fit") {
				if (v !== "contain" && v !== "cover" && v !== "fill") {
					return `${at}: "fit" should be "contain", "cover" or "fill".`;
				}
			} else if (k === "inkAs") {
				if (v !== "flat" && v !== "tone" && v !== "lines" && v !== "edges") {
					return `${at}: "inkAs" should be "flat", "tone", "lines" or "edges".`;
				}
			} else if (k === "pad" || k === "hug") {
				if (!Array.isArray(v) || v.length !== 2 || !v.every(isNumber)) {
					return `${at}: "${k}" should be two numbers (room left, right).`;
				}
			} else if (k === "called") {
				const called = parseCalled(v, `${at} "called"`);
				if (called !== undefined) {
					return called;
				}
			} else if (k === "in" || k === "out" || k === "loop") {
				const motion = parseMotion(v, `${at} "${k}"`);
				if (typeof motion === "string") {
					return motion;
				}
			} else {
				return `${at}: unknown field "${k}".`;
			}
		}
		for (const k of ["x", "y", "w", "h"]) {
			if (!isNumber(p[k])) {
				return `${at}: "${k}" is needed.`;
			}
		}
		if (
			p.slot !== undefined &&
			(!Number.isInteger(p.slot) || (p.slot as number) < 0)
		) {
			return `${at}: "slot" should be 0 to 4.`;
		}
		if (p.called !== undefined && p.slot === undefined) {
			return `${at}: "called" is a starter's look: it needs his "slot".`;
		}
		if (
			p.inkLine !== undefined &&
			!((p.inkLine as number) > 0 && (p.inkLine as number) <= 0.2)
		) {
			return `${at}: "inkLine" should be a share of the picture, more than 0 and at most 0.2.`;
		}
		if (p.headSpan !== undefined && !((p.headSpan as number) > 0)) {
			return `${at}: "headSpan" should be more than 0.`;
		}
	}
	return raw as unknown as LeadInBarStyle;
};

// (A look for the story cards - see LeadInCardSkin.)
const SKIN_STRINGS = new Set([
	"font",
	"bodyFont",
	"background",
	"image",
	"border",
	"shadow",
	"ink",
	"dim",
	"head",
	"headInk",
	"mark",
	"edge",
	"rule",
	"team",
	"teamInk",
	"lead",
	"leadInk",
	"meter",
	"track",
	"label",
	"labelInk",
]);
const SKIN_NUMBERS = new Set([
	"spacing",
	"imageOpacity",
	"imageSize",
	"radius",
	"fontScale",
]);
const SKIN_BOOLEANS = new Set(["upper", "italic"]);
const parseFonts = (raw: unknown): string | undefined => {
	if (!Array.isArray(raw) || raw.length > MAX_FONTS) {
		return `"fonts" should be a list (at most ${MAX_FONTS}).`;
	}
	for (const [i, f] of raw.entries()) {
		if (
			!isObject(f) ||
			typeof f.name !== "string" ||
			!f.name.trim() ||
			typeof f.src !== "string" ||
			Object.keys(f).some((k) => k !== "name" && k !== "src")
		) {
			return `font ${i + 1} should be { "name": ..., "src": ... }.`;
		}
	}
	return undefined;
};
const parseTeamColors = (teams: unknown): string | undefined => {
	if (!isObject(teams) || Object.keys(teams).length > MAX_TEAM_COLORS) {
		return `"teamColors" should be an object of abbreviations (at most ${MAX_TEAM_COLORS}).`;
	}
	for (const [abbrev, colors] of Object.entries(teams)) {
		if (
			!Array.isArray(colors) ||
			colors.length < 1 ||
			colors.length > 4 ||
			colors.some((c) => typeof c !== "string")
		) {
			return `"teamColors" ${abbrev} should be a list of 1 to 4 colors.`;
		}
	}
	return undefined;
};
export const parseLeadInCardSkin = (raw: unknown): LeadInCardSkin | string => {
	if (!isObject(raw)) {
		return "Expected a JSON object.";
	}
	for (const [k, v] of Object.entries(raw)) {
		if (SKIN_STRINGS.has(k)) {
			if (typeof v !== "string") {
				return `"${k}" should be text.`;
			}
		} else if (SKIN_NUMBERS.has(k)) {
			if (!isNumber(v)) {
				return `"${k}" should be a number.`;
			}
		} else if (SKIN_BOOLEANS.has(k)) {
			if (typeof v !== "boolean") {
				return `"${k}" should be true or false.`;
			}
		} else if (k === "fonts") {
			const problem = parseFonts(v);
			if (problem) {
				return problem;
			}
		} else if (k === "teamColors") {
			const problem = parseTeamColors(v);
			if (problem) {
				return problem;
			}
		} else {
			return `unknown field "${k}".`;
		}
	}
	return raw as LeadInCardSkin;
};

const parseLeadInOpen = (raw: unknown): LeadInOpen | string => {
	if (!isObject(raw)) {
		return "Expected a JSON object.";
	}
	const out: LeadInOpen = {};
	for (const [key, v] of Object.entries(raw)) {
		if (key === "over") {
			if (v !== "city") {
				return `"over" should be "city".`;
			}
			out.over = v;
		} else if (key === "image") {
			if (typeof v !== "string") {
				return `"image" should be text.`;
			}
			out.image = v;
		} else if (key === "title" || key === "hold") {
			const bar = parseLeadInBar(v);
			if (typeof bar === "string") {
				return `${key}: ${bar}`;
			}
			out[key] = bar;
		} else {
			return `unknown field "${key}" (title, hold, over, image).`;
		}
	}
	return out.title || out.hold || out.over
		? out
		: `It should have a "title" or a "hold".`;
};

export const parseLeadInBars = (raw: unknown): LeadInBars | string => {
	if (!isObject(raw)) {
		return `"leadIn" should be an object.`;
	}
	const out: LeadInBars = {};
	for (const key of Object.keys(raw)) {
		if (key === "cards") {
			const skin = parseLeadInCardSkin(raw.cards);
			if (typeof skin === "string") {
				return `"leadIn" cards: ${skin}`;
			}
			out.cards = skin;
			continue;
		}
		if (key === "open") {
			const open = parseLeadInOpen(raw.open);
			if (typeof open === "string") {
				return `"leadIn" open: ${open}`;
			}
			out.open = open;
			continue;
		}
		if (!(BARS as readonly string[]).includes(key)) {
			return `"leadIn": unknown bar "${key}" (${[...BARS, "open", "cards"].join(", ")}).`;
		}
		const bar = parseLeadInBar(raw[key]);
		if (typeof bar === "string") {
			return `"leadIn" ${key}: ${bar}`;
		}
		out[key as (typeof BARS)[number]] = bar;
	}
	return out;
};

// Every picture and font a network's lead-in links to (its bars', its
// cards').
export const leadInURLs = (
	bars: LeadInBars | undefined,
): { url: string; font: boolean }[] => [
	...[
		...BARS.map((key) => bars?.[key]),
		...OPEN_PARTS.map((key) => bars?.open?.[key]),
	].flatMap((bar) => {
		return bar
			? [
					...(bar.image === undefined ? [] : [{ url: bar.image, font: false }]),
					...bar.pieces.flatMap((p) =>
						p.image === undefined ? [] : [{ url: p.image, font: false }],
					),
					...(bar.fonts ?? []).map((f) => ({ url: f.src, font: true })),
				]
			: [];
	}),
	...(bars?.open?.image === undefined
		? []
		: [{ url: bars.open.image, font: false }]),
	...(bars?.cards
		? [
				...[bars.cards.image, bars.cards.mark].flatMap((url) =>
					url === undefined ? [] : [{ url, font: false }],
				),
				...(bars.cards.fonts ?? []).map((f) => ({ url: f.src, font: true })),
			]
		: []),
];

// A bar with its pictures and fonts, `f` making each link what it should be
// (undefined: let go of it).
const mapBar = async (
	bar: LeadInBarStyle,
	f: (url: string) => Promise<string | undefined>,
): Promise<LeadInBarStyle> => {
	const next: LeadInBarStyle = { ...bar };
	if (bar.image !== undefined) {
		const image = await f(bar.image);
		if (image === undefined) {
			delete next.image;
		} else {
			next.image = image;
		}
	}
	if (bar.fonts) {
		const fonts = [];
		for (const font of bar.fonts) {
			const src = await f(font.src);
			if (src !== undefined) {
				fonts.push({ ...font, src });
			}
		}
		next.fonts = fonts;
	}
	const pieces: LeadInBarPiece[] = [];
	for (const p of bar.pieces) {
		if (p.image === undefined) {
			pieces.push(p);
			continue;
		}
		const image = await f(p.image);
		if (image === undefined) {
			const { image: _, ...rest } = p;
			pieces.push(rest);
		} else {
			pieces.push({ ...p, image });
		}
	}
	next.pieces = pieces;
	return next;
};

export const mapLeadInURLs = async (
	bars: LeadInBars,
	f: (url: string) => Promise<string | undefined>,
): Promise<LeadInBars> => {
	const out: LeadInBars = {};
	for (const key of BARS) {
		const bar = bars[key];
		if (bar) {
			out[key] = await mapBar(bar, f);
		}
	}
	if (bars.open) {
		const open: LeadInOpen = { ...bars.open };
		for (const key of OPEN_PARTS) {
			const part = bars.open[key];
			if (part) {
				open[key] = await mapBar(part, f);
			}
		}
		if (bars.open.image !== undefined) {
			open.image = await f(bars.open.image);
		}
		out.open = open;
	}
	if (bars.cards) {
		const cards: LeadInCardSkin = { ...bars.cards };
		for (const k of ["image", "mark"] as const) {
			const url = bars.cards[k];
			if (url !== undefined) {
				const to = await f(url);
				if (to === undefined) {
					delete cards[k];
				} else {
					cards[k] = to;
				}
			}
		}
		if (bars.cards.fonts) {
			const fonts = [];
			for (const font of bars.cards.fonts) {
				const src = await f(font.src);
				if (src !== undefined) {
					fonts.push({ ...font, src });
				}
			}
			cards.fonts = fonts;
		}
		out.cards = cards;
	}
	return out;
};

// The pictures ("pic:<id>") they keep in the league.
export const leadInPictureIds = (bars: LeadInBars | undefined) =>
	leadInURLs(bars).flatMap(({ url }) =>
		url.startsWith("pic:") ? [url.slice(4)] : [],
	);
