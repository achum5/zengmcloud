// THE OTHER CARDS A SEASON CAN BRING A PLAYER besides his own card for it,
// the way a real set has its subsets: award cards, team leaders, career
// milestones, big games, big seasons, the playoffs, a farewell, draft picks,
// and a card with the team he left when he changed teams in the middle of a
// season. Every one is worked out from records the game keeps, in fixed
// words.

export type CardKindId =
	| "insert"
	| "leader"
	| "milestone"
	| "game"
	| "feat"
	| "playoffs"
	| "farewell"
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
	{ id: "leader", label: "Team Leaders" },
	{ id: "milestone", label: "Milestones" },
	{ id: "game", label: "Big Games" },
	{ id: "feat", label: "Big Seasons" },
	{ id: "playoffs", label: "Playoffs" },
	{ id: "farewell", label: "Farewells" },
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

// ---------------------------------------------------------- team leaders

export type LeaderStat = "pts" | "trb" | "ast";

// What one player did for one team in a season, in all.
export type TeamLine = { pid: number; gp: number } & Record<LeaderStat, number>;

// Something he led his team in, and how many a game.
export type Led = { stat: LeaderStat; perGame: number };

const LEADER_STATS: { key: LeaderStat; column: string; unit: string }[] = [
	{ key: "pts", column: "PTS", unit: "pts" },
	{ key: "trb", column: "REB", unit: "reb" },
	{ key: "ast", column: "AST", unit: "ast" },
];

// Who led a team in points, rebounds and assists a game, by player. Only
// the players who were in at least half as many games for it as its busiest
// player count (a few big nights before a trade lead nobody).
export const teamLeaders = (lines: TeamLine[]): Map<number, Led[]> => {
	const most = Math.max(0, ...lines.map((line) => line.gp));
	const enough = lines.filter((line) => line.gp > 0 && line.gp >= most / 2);
	const leaders = new Map<number, Led[]>();
	for (const { key } of LEADER_STATS) {
		let best: TeamLine | undefined;
		for (const line of enough) {
			if (
				!best ||
				line[key] / line.gp > best[key] / best.gp ||
				(line[key] / line.gp === best[key] / best.gp &&
					(line[key] > best[key] ||
						(line[key] === best[key] && line.pid < best.pid)))
			) {
				best = line;
			}
		}
		if (best && best[key] > 0) {
			leaders.set(best.pid, [
				...(leaders.get(best.pid) ?? []),
				{ stat: key, perGame: best[key] / best.gp },
			]);
		}
	}
	return leaders;
};

// One card for everything he led a team in: what it is called, what its
// banner says and the line on its back.
export const leaderCard = (led: Led[], abbrev: string) => {
	const stats = led.map(
		({ stat, perGame }) =>
			[LEADER_STATS.find((row) => row.key === stat)!, perGame] as const,
	);
	return {
		label: "Team Leader",
		special: `Team Leader · ${stats.map(([row]) => row.column).join(", ")}`,
		fact: `Led ${abbrev}: ${stats
			.map(([row, perGame]) => `${perGame.toFixed(1)} ${row.unit}`)
			.join(", ")}`,
	};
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

// ----------------------------------------------------------- big seasons

// What he did in one regular season in all, for every team he played for.
export type SeasonTotals = {
	gp: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
};

// The averages that make a season a big one...
const BIG_AVERAGES: {
	key: "pts" | "trb" | "ast" | "stl" | "blk";
	min: number;
	many: string;
}[] = [
	{ key: "pts", min: 30, many: "Points" },
	{ key: "trb", min: 13, many: "Rebounds" },
	{ key: "ast", min: 10, many: "Assists" },
	{ key: "stl", min: 2.5, many: "Steals" },
	{ key: "blk", min: 2.5, many: "Blocks" },
];
// ...for a player who was in this share of the season's games...
const ENOUGH_GAMES = 0.7;
// ...and what he can pile up in 82 games of 48 minutes.
const BIG_POINTS = 2000;
const BIG_SEASON_THREES = 300;
// A 50-40-90 season: these percentages from the field, from three and at
// the line, on at least this many makes of each.
const SHOOTING = [
	{ made: "fg", tried: "fga", pct: 50, makes: 300 },
	{ made: "tp", tried: "tpa", pct: 40, makes: 82 },
	{ made: "ft", tried: "fta", pct: 90, makes: 125 },
] as const;

// The big seasons: a card for each mark his season reached. `numGames` is
// how long that season was and `factor` scales the marks in a league whose
// games are shorter or longer than 48 minutes.
export const bigSeasons = (
	totals: SeasonTotals,
	season: number,
	{ numGames = 82, factor = 1 }: { numGames?: number; factor?: number } = {},
): CardExtra[] => {
	const seasons: CardExtra[] = [];
	const { gp } = totals;
	if (!(gp > 0)) {
		return seasons;
	}
	const inAll = (numGames / 82) * factor;
	const regular = gp >= ENOUGH_GAMES * numGames;
	const each = (key: (typeof BIG_AVERAGES)[number]["key"]) => totals[key] / gp;

	for (const { key, min, many } of BIG_AVERAGES) {
		if (regular && each(key) >= min * factor) {
			const shown = each(key).toFixed(1);
			seasons.push({
				label: `${shown} ${many} a Game`,
				fact: `${shown} ${many.toLowerCase()} a game in ${season}`,
			});
		} else if (key === "pts" && totals.pts >= BIG_POINTS * inAll) {
			// (One card for his scoring: the average if it is a big one,
			// or else the pile.)
			seasons.push({
				label: `${commas(totals.pts)}-Point Season`,
				fact: `${commas(totals.pts)} points in ${season}`,
			});
		}
	}
	if (totals.tp >= BIG_SEASON_THREES * inAll) {
		seasons.push({
			label: `${commas(totals.tp)} Threes in a Season`,
			fact: `${commas(totals.tp)} threes in ${season}`,
		});
	}
	if (
		regular &&
		(["pts", "trb", "ast"] as const).every((key) => each(key) >= 10 * factor)
	) {
		seasons.push({
			label: "Triple-Double Average",
			fact: `Averaged a triple-double in ${season}`,
		});
	}
	if (
		SHOOTING.every(
			({ made, tried, pct, makes }) =>
				totals[made] >= makes * inAll &&
				totals[made] * 100 >= pct * totals[tried],
		)
	) {
		seasons.push({
			label: "50-40-90 Season",
			fact: `A 50-40-90 season in ${season}`,
		});
	}
	return seasons;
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

// A farewell card comes with the last season of a player who retired after
// this many years in the league, counted from his draft - or after fewer, if
// he was ever an All-Star.
const FAREWELL_YEARS = 12;

export const farewellCard = ({
	lastSeason,
	draftYear,
	retiredYear,
	bornYear,
	diedYear,
	allStar = false,
}: {
	lastSeason: number;
	draftYear: number | undefined;
	retiredYear: number | undefined;
	bornYear: number | undefined;
	diedYear?: number;
	allStar?: boolean;
}): CardExtra | undefined => {
	const years = draftYear === undefined ? 0 : lastSeason - draftYear;
	if (years < FAREWELL_YEARS && !allStar) {
		return undefined;
	}
	// (When he stopped, if the game has a year for it that makes sense.)
	const year =
		retiredYear !== undefined &&
		Number.isFinite(retiredYear) &&
		retiredYear >= lastSeason
			? retiredYear
			: lastSeason;
	// None for a player who died while he was still playing.
	if (diedYear !== undefined && diedYear <= year) {
		return undefined;
	}
	return {
		label: "Final Season",
		fact:
			bornYear === undefined
				? `Retired in ${year}`
				: `Retired in ${year} at age ${year - bornYear}`,
	};
};

export const draftCardLabel = (draft: {
	year: number;
	round: number;
	pick: number;
}) => `${draft.year} Draft · Rd ${draft.round}, Pick ${draft.pick}`;
