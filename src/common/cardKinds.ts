// THE OTHER CARDS A SEASON CAN BRING A PLAYER besides his own card for it,
// the way a real set has its subsets: award cards, career milestones, big
// games, the playoffs, draft picks, and a card with the team he left when he
// changed teams in the middle of a season. Every one is worked out from
// records the game keeps, in fixed words.

export type CardKindId =
	| "insert"
	| "milestone"
	| "game"
	| "playoffs"
	| "draft"
	| "traded";

export type CardKind = {
	id: CardKindId;
	// What the Trading Cards page calls the cards of this kind.
	label: string;
	// Printed on plain stock, like a base card. The rest have a foil of their
	// own (tools/cards/foils.py).
	plain?: boolean;
};

// In the order they are shown, after a season's own cards.
export const CARD_KINDS: CardKind[] = [
	{ id: "insert", label: "Awards" },
	{ id: "milestone", label: "Milestones" },
	{ id: "game", label: "Big Games" },
	{ id: "playoffs", label: "Playoffs" },
	{ id: "draft", label: "Draft" },
	{ id: "traded", label: "Traded", plain: true },
];

const kindsById = new Map<string, CardKind>(
	CARD_KINDS.map((kind) => [kind.id, kind]),
);

// Whether a card of this version or kind is printed on foil.
export const cardShines = (id: string | undefined) =>
	id !== undefined && id !== "base" && !kindsById.get(id)?.plain;

// What a card of one of these kinds says: on its front (and under it in a
// list), and the line about it on its back.
export type CardExtra = { label: string; fact: string };

const commas = (n: number) => n.toLocaleString("en-US");

const ordinal = (n: number) => {
	const tens = n % 100;
	const ones = n % 10;
	const end =
		tens >= 11 && tens <= 13
			? "th"
			: ones === 1
				? "st"
				: ones === 2
					? "nd"
					: ones === 3
						? "rd"
						: "th";
	return `${commas(n)}${end}`;
};

// ------------------------------------------------------------ milestones

export type CareerCount = "pts" | "trb" | "ast" | "stl" | "blk" | "tp" | "gp";
export type CareerCounts = Record<CareerCount, number>;

// The round numbers a career passes, regular season only: the first one
// that counts, and how far apart the ones after it are.
const MILESTONES: {
	key: CareerCount;
	first: number;
	step: number;
	many: string;
	one: string;
}[] = [
	{ key: "pts", first: 10000, step: 5000, many: "Points", one: "point" },
	{ key: "trb", first: 5000, step: 2500, many: "Rebounds", one: "rebound" },
	{ key: "ast", first: 5000, step: 2500, many: "Assists", one: "assist" },
	{ key: "stl", first: 1000, step: 500, many: "Steals", one: "steal" },
	{ key: "blk", first: 1000, step: 500, many: "Blocks", one: "block" },
	{
		key: "tp",
		first: 1000,
		step: 500,
		many: "Three-Pointers",
		one: "three-pointer",
	},
	{ key: "gp", first: 1000, step: 250, many: "Games", one: "game" },
];

// The milestones a career passed in one season, from its totals before the
// season and after it: the highest mark of each kind (a season that takes
// him past both 1,000 and 1,500 steals - a long one - makes one card).
export const careerMilestones = (
	before: CareerCounts,
	after: CareerCounts,
): CardExtra[] => {
	const passed: CardExtra[] = [];
	for (const { key, first, step, many, one } of MILESTONES) {
		if (after[key] < first) {
			continue;
		}
		const mark = first + Math.floor((after[key] - first) / step) * step;
		if (before[key] >= mark) {
			continue;
		}
		passed.push({
			label: `${commas(mark)} Career ${many}`,
			fact: `${ordinal(mark)} career ${one}`,
		});
	}
	return passed;
};

// ------------------------------------------------------------- big games

// His most in a game that season, and how many games of each rare kind.
export type SeasonHighs = {
	pts?: number;
	trb?: number;
	ast?: number;
	stl?: number;
	blk?: number;
	tp?: number;
	td?: number;
	qd?: number;
	fxf?: number;
};

// The same marks the game's own Statistical Feats page goes by.
const BIG_GAMES: {
	key: "pts" | "trb" | "ast" | "stl" | "blk";
	min: number;
	one: string;
	many: string;
}[] = [
	{ key: "pts", min: 50, one: "Point", many: "points" },
	{ key: "trb", min: 25, one: "Rebound", many: "rebounds" },
	{ key: "ast", min: 20, one: "Assist", many: "assists" },
	{ key: "stl", min: 10, one: "Steal", many: "steals" },
	{ key: "blk", min: 10, one: "Block", many: "blocks" },
];
const BIG_THREES = 10;
const MANY_TRIPLE_DOUBLES = 10;

// The big games of one season (or one postseason): a card for his most
// points if it was 50 or more, and so on. `factor` scales the marks in a
// league whose games are shorter or longer than 48 minutes.
export const bigGames = (
	highs: SeasonHighs,
	season: number,
	{
		playoffs = false,
		factor = 1,
	}: { playoffs?: boolean; factor?: number } = {},
): CardExtra[] => {
	const games: CardExtra[] = [];
	const where = playoffs ? `a ${season} playoff game` : `a game in ${season}`;
	for (const { key, min, one, many } of BIG_GAMES) {
		const most = highs[key] ?? 0;
		if (most >= min * factor) {
			games.push({
				label: `${most}-${one} ${playoffs ? "Playoff " : ""}Game`,
				fact: `${most} ${many} in ${where}`,
			});
		}
	}
	const threes = highs.tp ?? 0;
	if (threes >= BIG_THREES * factor) {
		games.push({
			label: `${threes} Threes in a ${playoffs ? "Playoff " : ""}Game`,
			fact: `${threes} threes in ${where}`,
		});
	}
	for (const [count, name] of [
		[highs.qd, "Quadruple-Double"],
		[highs.fxf, "Five-by-Five"],
	] as const) {
		if ((count ?? 0) > 0) {
			games.push({
				label: playoffs ? `Playoff ${name}` : name,
				fact: playoffs
					? `A ${season} playoff ${name.toLowerCase()}`
					: `A ${name.toLowerCase()} in ${season}`,
			});
		}
	}
	const tripleDoubles = highs.td ?? 0;
	if (!playoffs && tripleDoubles >= MANY_TRIPLE_DOUBLES) {
		games.push({
			label: `${tripleDoubles} Triple-Doubles`,
			fact: `${tripleDoubles} triple-doubles in ${season}`,
		});
	}
	return games;
};

// ---------------------------------------------------------------- others

// How far his team went, as the game names the round ("conference finals",
// "finals", or nothing for an early round): "2016 Conference Finals".
export const playoffCardLabel = (season: number, round: string | undefined) => {
	const named =
		round === undefined || /^\d|round|play-in/.test(round)
			? "Playoffs"
			: round.replace(/\b[a-z]/g, (letter) => letter.toUpperCase());
	return `${season} ${named}`;
};

export const draftCardLabel = (draft: {
	year: number;
	round: number;
	pick: number;
}) => `${draft.year} Draft · Rd ${draft.round}, Pick ${draft.pick}`;
