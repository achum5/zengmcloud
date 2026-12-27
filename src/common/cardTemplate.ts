// TRADING CARD TEMPLATES: a card design with empty slots that any player, in
// any season, is filled into. The same shape as a league's score bug (see
// ScoreBugStyle): pieces placed in the card's own units, CSS written as it is
// with the team's colors named in it ("team0", "team1", "team2", or
// "teamInk" - white or black, whichever reads on team0), and fonts the
// template brings by URL.
//
// The game's own templates live in cardTemplateDefaults.ts. A template pack
// (Global Settings > Trading Cards) is a JSON file holding more of them, in
// exactly this shape - so anyone can start from a default and change it.

export type CardPieceShow =
	// Only what it looks like: a panel, a stripe, a frame, a shape.
	| "box"
	// Words, with {tokens} filled from the card (see CARD_TOKENS).
	| "text"
	// The player: his face in that season's uniform, or his photo.
	| "picture"
	// A picture the template brings (`src`): art, a logo, a texture.
	| "image"
	// A shiny version's foil (Silver and up, award cards), nothing on a base
	// card. What comes after it in the list is printed over the foil.
	| "foil"
	// A table of his seasons up to the card's season, and his career line.
	| "stats"
	// The card's season in a few big numbers (PTS 27.4 · REB 12.8 ...).
	| "line"
	// A few of his ratings that season.
	| "ratings"
	// Highlight lines from his record, up to the card's season.
	| "facts";

export type CardStatKey =
	| "season"
	| "team"
	| "gp"
	| "min"
	| "pts"
	| "trb"
	| "ast"
	| "stl"
	| "blk"
	| "fgp"
	| "tpp"
	| "ftp";

export type CardPiece = {
	show: CardPieceShow;
	x: number;
	y: number;
	w: number;
	h: number;
	// Lettering.
	color?: string;
	size?: number;
	weight?: number;
	font?: string;
	align?: "left" | "center" | "right";
	italic?: boolean;
	upper?: boolean;
	spacing?: number;
	lineHeight?: number;
	// How it looks, as CSS (team colors named in it, see above).
	background?: string;
	border?: string;
	radius?: number;
	opacity?: number;
	clip?: string;
	shadow?: string;
	blend?: string;
	// CSS mask-image and filter (a drop shadow under a cut-out player).
	mask?: string;
	filter?: string;
	rotate?: number;
	padding?: number;
	// "text": what it says.
	text?: string;
	// "text": shrink a longer name to fit, at most this many letters at `size`.
	letters?: number;
	// "image": a URL, and a smaller copy of it for small cards if there is one.
	// With `tile` the picture repeats across the box, each copy that many
	// card units wide and high (a paper grain).
	src?: string;
	small?: string;
	fit?: "contain" | "cover";
	tile?: number;
	// "picture": how wide the face is, as a share of the box (1, the box's
	// width), and how far it sits up from the box's bottom, in card units.
	zoom?: number;
	lift?: number;
	// "stats" and "line": which numbers, in order. "stats": how many seasons
	// at most (the latest), and whether a career line follows.
	columns?: CardStatKey[];
	rows?: number;
	career?: boolean;
	// "stats", "line", "ratings": the color and background of their labels,
	// and the rule between rows.
	labelColor?: string;
	labelBackground?: string;
	rule?: string;
	// "ratings": which, and drawn as "bars", "boxes" or "inline".
	ratings?: string[];
	style?: "bars" | "boxes" | "inline";
	// "facts": how many lines at most, and what starts each.
	max?: number;
	bullet?: string;
};

export type CardFace = {
	background?: string;
	pieces: CardPiece[];
};

export type CardFont = {
	name: string;
	src: string;
	weight?: string;
	style?: "normal" | "italic";
};

export type CardTemplate = {
	id: string;
	name: string;
	// The card's size in its own units. A standard card is 2.5 by 3.5.
	width: number;
	height: number;
	radius?: number;
	// Lettering it brings: `name` is what a piece's `font` says. `weight` is
	// the weights the file has ("700", or "100 900" for a variable font) and
	// `style` "italic" for an italic file - several files can share a name.
	fonts?: CardFont[];
	front: CardFace;
	back: CardFace;
	// Where a shiny version's foil goes on the front when no "foil" piece
	// places it (the whole card if left out). It is laid over everything.
	shine?: { x: number; y: number; w: number; h: number; radius?: number };
	// How much the card glints when it is tilted: 0 for matte stock, 1 for
	// a full gloss (0.5 if left out).
	gloss?: number;
	// The seasons an imported design is used for (every season if left out).
	// Where several fit a season, each player's card gets one of them.
	seasons?: { from?: number; to?: number };
};

// One player as of one season, everything a card can show. "As of" matters:
// a 1997 card cannot know about his 2003 MVP, so stats and facts stop at the
// card's season.
export type CardStatRow = {
	season: number;
	team: string;
	gp: number;
	min: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	fgp: number;
	tpp: number;
	ftp: number;
};

export type CardSubject = {
	pid: number;
	season: number;
	first: string;
	last: string;
	pos: string;
	jerseyNumber?: string;
	hgt: number;
	weight: number;
	born?: { year: number; loc?: string };
	college?: string;
	draft?: { year: number; round: number; pick: number; abbrev?: string };
	team: {
		region: string;
		name: string;
		abbrev: string;
		colors: [string, string, string];
	};
	ovr: number;
	pot: number;
	ratings: Record<string, number>;
	// Ratings left off: No Visible Ratings (not the user's own player), or a
	// league that shows only the tens digit.
	ratingsHidden?: boolean;
	rows: CardStatRow[];
	career?: CardStatRow;
	facts: string[];
	rookie: boolean;
	// How he looks: a face (drawn in `jersey`, the team's uniform style) or a
	// photo.
	look: {
		face?: unknown;
		imgURL?: string;
		jersey?: string;
		colors?: [string, string, string];
		// The team whose uniform that is, and the season.
		tid?: number;
		season?: number;
	};
	// The uniform he is drawn in when it is not the one he wore last that
	// season: the team that drafted him, or the team he left.
	wear?: {
		colors: [string, string, string];
		jersey?: string;
		tid?: number;
	};
	// The card's number in its set, when it has one.
	card?: number;
	// What makes it a special card, said on it ("2016 Most Valuable Player").
	special?: string;
	// Which version of the card it is (see cardTiers.ts): its name, its color,
	// how many were made and which of them this is.
	tier?: CardTierShown;
};

export type CardTierShown = {
	id: string;
	label: string;
	color?: string;
	foil?: string;
	of?: number;
	serial?: number;
};

const POS_LONG: Record<string, string> = {
	PG: "Point Guard",
	G: "Guard",
	SG: "Shooting Guard",
	GF: "Guard-Forward",
	SF: "Small Forward",
	F: "Forward",
	PF: "Power Forward",
	FC: "Forward-Center",
	C: "Center",
};

export const feetInches = (inches: number) =>
	inches > 0 ? `${Math.floor(inches / 12)}-${Math.round(inches % 12)}` : "";

// The {tokens} a "text" piece can say.
export const CARD_TOKENS: Record<string, (s: CardSubject) => string> = {
	first: (s) => s.first,
	last: (s) => s.last,
	name: (s) => `${s.first} ${s.last}`.trim(),
	team: (s) => s.team.name,
	region: (s) => s.team.region,
	abbrev: (s) => s.team.abbrev,
	pos: (s) => s.pos,
	posLong: (s) => POS_LONG[s.pos] ?? s.pos,
	num: (s) => s.jerseyNumber ?? "",
	season: (s) => String(s.season),
	card: (s) => (s.card === undefined ? "" : String(s.card)),
	ht: (s) => feetInches(s.hgt),
	wt: (s) => (s.weight > 0 ? String(s.weight) : ""),
	born: (s) => (s.born ? String(s.born.year) : ""),
	bornFull: (s) =>
		s.born ? [String(s.born.year), s.born.loc].filter(Boolean).join(", ") : "",
	bornLoc: (s) => s.born?.loc ?? "",
	age: (s) => (s.born ? String(s.season - s.born.year) : ""),
	college: (s) => s.college || "None",
	draft: (s) =>
		s.draft && s.draft.round > 0
			? `${s.draft.year}, Rd ${s.draft.round}, Pick ${s.draft.pick}`
			: s.draft
				? "Undrafted"
				: "",
	drafted: (s) =>
		s.draft && s.draft.round > 0
			? `Drafted ${s.draft.year}, Rd ${s.draft.round}, Pick ${s.draft.pick}`
			: s.draft
				? "Undrafted"
				: "",
	ovr: (s) => (s.ratingsHidden ? "?" : String(s.ovr)),
	pot: (s) => (s.ratingsHidden ? "?" : String(s.pot)),
	rc: (s) => (s.rookie ? "RC" : ""),
	rookie: (s) => (s.rookie ? "Rookie" : ""),
	special: (s) => s.special ?? "",
	tier: (s) => (s.tier && s.tier.id !== "base" ? s.tier.label : ""),
	serial: (s) =>
		s.tier?.of !== undefined && s.tier.serial !== undefined
			? `${s.tier.serial}/${s.tier.of}`
			: "",
	// Collectors prize a serial that matches the player's jersey number.
	match: (s) =>
		s.tier?.serial !== undefined &&
		s.jerseyNumber !== undefined &&
		String(s.tier.serial) === s.jerseyNumber
			? "Jersey number match"
			: "",
};

const TOKEN = /{(\w+)}/g;

export const cardText = (text: string, subject: CardSubject) =>
	text.replace(TOKEN, (all, key: string) => {
		const fill = CARD_TOKENS[key];
		return fill ? fill(subject) : all;
	});

// Whether a piece's text has anything in it once filled - "{rc}" on a card
// that isn't his rookie card says nothing, and its box isn't drawn either.
export const cardTextShown = (text: string, subject: CardSubject) =>
	!(subject.ratingsHidden && /{(?:ovr|pot)}/.test(text)) &&
	cardText(text, subject).trim() !== "";

// White or black, whichever reads on a color.
export const inkOn = (hex: string) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	if (!m) {
		return "#fff";
	}
	const n = Number.parseInt(m[1]!, 16);
	const r = (n >> 16) & 255;
	const g = (n >> 8) & 255;
	const b = n & 255;
	return 0.299 * r + 0.587 * g + 0.114 * b > 150 ? "#111" : "#fff";
};

const luminance = (hex: string) => {
	const m = /^#?([\da-f]{6})$/i.exec(hex.trim());
	if (!m) {
		return 0.5;
	}
	const n = Number.parseInt(m[1]!, 16);
	return (
		(0.299 * ((n >> 16) & 255) + 0.587 * ((n >> 8) & 255) + 0.114 * (n & 255)) /
		255
	);
};

// "team0".."team2" (the team's colors), "teamInk" (white or black on team0),
// "team1Ink" and "team2Ink" (the same on those), "teamDark" and "teamLight"
// (the darkest and lightest of the three - a rule or a label that has to read
// on a plain card, whatever the team wears).
const TEAM_COLOR =
	/(?<![\w./-])team(?:([0-2])(Ink)?|(Ink|Dark|Light))(?![\w.-])/g;

// "tier(<css>)": the card version's color on a numbered or 1/1 card, and
// <css> on a plain one - a frame that turns gold on a Gold card.
const TIER_COLOR = /tier\(([^()]*(?:\([^()]*\)[^()]*)*)\)/g;

// "foil(<css>)": the same for text stamped on the card, like the serial number
// (the black 1/1 stamps in silver).
const FOIL_COLOR = /foil\(([^()]*(?:\([^()]*\)[^()]*)*)\)/g;

// A template's CSS with the team's colors (and the card version's) written in.
export const teamCSS = (
	css: string | undefined,
	colors: [string, string, string],
	tierColor?: string,
	foilColor?: string,
) =>
	css
		?.replace(TIER_COLOR, (_all, fallback: string) => tierColor ?? fallback)
		.replace(FOIL_COLOR, (_all, fallback: string) => foilColor ?? fallback)
		.replace(
			TEAM_COLOR,
			(
				_all,
				index: string | undefined,
				ink: string | undefined,
				word: string | undefined,
			) => {
				if (index !== undefined) {
					const color = colors[Number(index)]!;
					return ink ? inkOn(color) : color;
				}
				if (word === "Ink") {
					return inkOn(colors[0]);
				}
				const sorted = [...colors].sort((a, b) => luminance(a) - luminance(b));
				return word === "Dark" ? sorted[0]! : sorted[2]!;
			},
		);

export const STAT_LABELS: Record<CardStatKey, string> = {
	season: "Yr",
	team: "Tm",
	gp: "G",
	min: "Min",
	pts: "Pts",
	trb: "Reb",
	ast: "Ast",
	stl: "Stl",
	blk: "Blk",
	fgp: "FG%",
	tpp: "3P%",
	ftp: "FT%",
};

export const statValue = (row: CardStatRow, key: CardStatKey) => {
	const v = row[key];
	if (key === "season" || key === "team" || key === "gp") {
		return String(v);
	}
	return (v as number).toFixed(1);
};

export const RATING_LABELS: Record<string, string> = {
	hgt: "Hgt",
	stre: "Str",
	spd: "Spd",
	jmp: "Jmp",
	endu: "End",
	ins: "Ins",
	dnk: "Dnk",
	ft: "FT",
	fg: "2Pt",
	tp: "3Pt",
	oiq: "oIQ",
	diq: "dIQ",
	drb: "Drb",
	pss: "Pss",
	reb: "Reb",
	ovr: "Ovr",
	pot: "Pot",
};

// --------------------------------------------------------------- checking

const SHOWS = new Set<CardPieceShow>([
	"box",
	"text",
	"picture",
	"image",
	"foil",
	"stats",
	"line",
	"ratings",
	"facts",
]);
const STAT_KEYS = new Set<string>(Object.keys(STAT_LABELS));
const PIECE_NUMBERS = new Set([
	"x",
	"y",
	"w",
	"h",
	"size",
	"weight",
	"spacing",
	"lineHeight",
	"radius",
	"opacity",
	"rotate",
	"padding",
	"letters",
	"zoom",
	"lift",
	"rows",
	"max",
	"tile",
]);
const PIECE_STRINGS = new Set([
	"color",
	"font",
	"background",
	"border",
	"clip",
	"shadow",
	"blend",
	"text",
	"src",
	"small",
	"labelColor",
	"labelBackground",
	"rule",
	"bullet",
	"mask",
	"filter",
]);
const PIECE_BOOLEANS = new Set(["italic", "upper", "career"]);
const MAX_PIECES = 80;
const MAX_FONTS = 6;

const isNumber = (v: unknown): v is number =>
	typeof v === "number" && Number.isFinite(v);
const isObject = (v: unknown): v is Record<string, unknown> =>
	typeof v === "object" && v !== null && !Array.isArray(v);

const parsePiece = (raw: unknown, where: string): CardPiece | string => {
	if (!isObject(raw)) {
		return `${where} should be an object.`;
	}
	if (!SHOWS.has(raw.show as CardPieceShow)) {
		return `${where}: "show" should be one of ${[...SHOWS].join(", ")}.`;
	}
	for (const [key, value] of Object.entries(raw)) {
		if (key === "show") {
			continue;
		}
		if (PIECE_NUMBERS.has(key)) {
			if (!isNumber(value)) {
				return `${where}: "${key}" should be a number.`;
			}
		} else if (PIECE_STRINGS.has(key)) {
			if (typeof value !== "string") {
				return `${where}: "${key}" should be text.`;
			}
		} else if (PIECE_BOOLEANS.has(key)) {
			if (typeof value !== "boolean") {
				return `${where}: "${key}" should be true or false.`;
			}
		} else if (key === "align") {
			if (value !== "left" && value !== "center" && value !== "right") {
				return `${where}: "align" should be "left", "center" or "right".`;
			}
		} else if (key === "fit") {
			if (value !== "contain" && value !== "cover") {
				return `${where}: "fit" should be "contain" or "cover".`;
			}
		} else if (key === "style") {
			if (value !== "bars" && value !== "boxes" && value !== "inline") {
				return `${where}: "style" should be "bars", "boxes" or "inline".`;
			}
		} else if (key === "columns") {
			if (
				!Array.isArray(value) ||
				value.some((c) => typeof c !== "string" || !STAT_KEYS.has(c))
			) {
				return `${where}: "columns" should list some of ${[...STAT_KEYS].join(", ")}.`;
			}
		} else if (key === "ratings") {
			if (
				!Array.isArray(value) ||
				value.some((c) => typeof c !== "string" || !(c in RATING_LABELS))
			) {
				return `${where}: "ratings" should list some of ${Object.keys(RATING_LABELS).join(", ")}.`;
			}
		} else {
			return `${where}: unknown field "${key}".`;
		}
	}
	for (const key of ["x", "y", "w", "h"] as const) {
		if (!isNumber(raw[key])) {
			return `${where}: "${key}" is needed.`;
		}
	}
	if (raw.show === "text" && typeof raw.text !== "string") {
		return `${where}: a "text" piece needs "text".`;
	}
	if (raw.show === "image" && typeof raw.src !== "string") {
		return `${where}: an "image" piece needs "src".`;
	}
	return raw as CardPiece;
};

const parseFace = (raw: unknown, where: string): CardFace | string => {
	if (!isObject(raw)) {
		return `"${where}" should be an object.`;
	}
	for (const key of Object.keys(raw)) {
		if (key !== "background" && key !== "pieces") {
			return `"${where}": unknown field "${key}".`;
		}
	}
	if (raw.background !== undefined && typeof raw.background !== "string") {
		return `"${where}.background" should be text.`;
	}
	if (!Array.isArray(raw.pieces) || raw.pieces.length > MAX_PIECES) {
		return `"${where}.pieces" should be a list of up to ${MAX_PIECES}.`;
	}
	const pieces: CardPiece[] = [];
	for (const [i, piece] of raw.pieces.entries()) {
		const parsed = parsePiece(piece, `${where} piece ${i + 1}`);
		if (typeof parsed === "string") {
			return parsed;
		}
		pieces.push(parsed);
	}
	return { ...(raw as CardFace), pieces };
};

// A template as read from a file, or what's wrong with it.
export const parseCardTemplate = (raw: unknown): CardTemplate | string => {
	if (!isObject(raw)) {
		return "A template should be a JSON object.";
	}
	for (const key of Object.keys(raw)) {
		if (
			![
				"id",
				"name",
				"width",
				"height",
				"radius",
				"fonts",
				"front",
				"back",
				"shine",
				"gloss",
				"seasons",
			].includes(key)
		) {
			return `Unknown field "${key}".`;
		}
	}
	if (typeof raw.id !== "string" || raw.id.trim() === "") {
		return `"id" should be text.`;
	}
	if (typeof raw.name !== "string" || raw.name.trim() === "") {
		return `"name" should be text.`;
	}
	if (
		!isNumber(raw.width) ||
		raw.width <= 0 ||
		!isNumber(raw.height) ||
		raw.height <= 0
	) {
		return `"width" and "height" should be positive numbers.`;
	}
	if (raw.radius !== undefined && !isNumber(raw.radius)) {
		return `"radius" should be a number.`;
	}
	if (raw.fonts !== undefined) {
		if (!Array.isArray(raw.fonts) || raw.fonts.length > MAX_FONTS) {
			return `"fonts" should be a list of up to ${MAX_FONTS}.`;
		}
		for (const font of raw.fonts) {
			if (
				!isObject(font) ||
				typeof font.name !== "string" ||
				typeof font.src !== "string"
			) {
				return `Each font needs a "name" and a "src".`;
			}
			if (
				font.weight !== undefined &&
				(typeof font.weight !== "string" ||
					!/^\d{3}( \d{3})?$/.test(font.weight))
			) {
				return `A font's "weight" should be like "700" or "100 900".`;
			}
			if (
				font.style !== undefined &&
				font.style !== "normal" &&
				font.style !== "italic"
			) {
				return `A font's "style" should be "normal" or "italic".`;
			}
		}
	}
	if (
		raw.shine !== undefined &&
		(!isObject(raw.shine) ||
			!isNumber(raw.shine.x) ||
			!isNumber(raw.shine.y) ||
			!isNumber(raw.shine.w) ||
			!isNumber(raw.shine.h))
	) {
		return `"shine" should have numbers "x", "y", "w" and "h".`;
	}
	if (
		raw.gloss !== undefined &&
		(!isNumber(raw.gloss) || raw.gloss < 0 || raw.gloss > 1)
	) {
		return `"gloss" should be a number from 0 to 1.`;
	}
	if (
		raw.seasons !== undefined &&
		(!isObject(raw.seasons) ||
			(raw.seasons.from !== undefined && !isNumber(raw.seasons.from)) ||
			(raw.seasons.to !== undefined && !isNumber(raw.seasons.to)))
	) {
		return `"seasons" should be like {"from": 1989, "to": 2002}.`;
	}
	const front = parseFace(raw.front, "front");
	if (typeof front === "string") {
		return front;
	}
	const back = parseFace(raw.back, "back");
	if (typeof back === "string") {
		return back;
	}
	return { ...(raw as CardTemplate), front, back };
};

// A file of designs: one template, or a list of them. Each problem is named
// by the design it is in.
export const MAX_IMPORTED_TEMPLATES = 300;
export const parseCardTemplates = (raw: unknown): CardTemplate[] | string => {
	const list = Array.isArray(raw) ? raw : [raw];
	if (list.length > MAX_IMPORTED_TEMPLATES) {
		return `Up to ${MAX_IMPORTED_TEMPLATES} designs.`;
	}
	const templates: CardTemplate[] = [];
	const ids = new Set<string>();
	for (const [i, item] of list.entries()) {
		const template = parseCardTemplate(item);
		const which =
			isObject(item) && typeof item.name === "string"
				? `"${item.name}"`
				: `Design ${i + 1}`;
		if (typeof template === "string") {
			return `${which}: ${template}`;
		}
		if (ids.has(template.id)) {
			return `${which}: another design has the id "${template.id}".`;
		}
		ids.add(template.id);
		templates.push(template);
	}
	return templates;
};

const fits = (template: CardTemplate, season: number) =>
	(template.seasons?.from ?? -Infinity) <= season &&
	season <= (template.seasons?.to ?? Infinity);

// The imported designs that fit a season, or none.
export const importedForSeason = (
	imported: CardTemplate[],
	season: number,
	pid: number,
): CardTemplate | undefined => {
	const fit = imported.filter((template) => fits(template, season));
	if (fit.length === 0) {
		return undefined;
	}
	// The same pick on every device and every time it is shown.
	return fit[Math.abs(Math.imul(pid + 1, 2654435761) ^ season) % fit.length];
};
