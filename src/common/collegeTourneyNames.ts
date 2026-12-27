import type { CollegeConf } from "./collegeTypes.ts";
import type { GameSite } from "./types.ts";
import {
	collegeTourneyPageOfRow,
	REGION_NAMES,
	REGIONS_DOWN,
	type CollegePlayoffSeries,
} from "./collegePlayoffSeries.ts";

// WHAT THE COLLEGE LEVEL CALLS ITS TOURNAMENTS, their rounds and regions,
// its early-season events and conference challenges. The game's own names
// are made up or plain ("National Tournament", "Regional Final"); a School
// Info file can name each (its tourneyNames, put on as the game attribute
// collegeTourneyNames by collegeLevel/schoolInfo.ts, and each conference's
// tournament as conferences[key].tourney).

export type CollegeTourneyKey = "national" | "second" | "conf" | "event";
export type CollegeEventWhen = "early" | "feast" | "xmas";

export type CollegeTourneyNames = {
	// The national tournament's four regions, in the game's order (the 1 and
	// 4 overall seeds' regions meet in one semifinal).
	regions?: string[];
	// Each tournament's rounds, the LAST first (the title game, the
	// semifinals, ...): a list shorter than the bracket leaves the early
	// rounds their own names. The national tournament has 7 (title game ...
	// opening round).
	rounds?: Partial<Record<CollegeTourneyKey, string[]>>;
	// The score bug strip's line for a game of each, with {name}, {region}
	// and {round} (collegeLevel/networks.ts collegeBugLine), and the rounds
	// as the strip says them, if not as above.
	bug?: Partial<Record<CollegeTourneyKey | "challenge", string>>;
	bugRounds?: Partial<Record<CollegeTourneyKey, string[]>>;
	// The early-season events, the most prestigious first (the best schools
	// go to the first): each made from next season's schedule on, with its
	// size (the game's events are 4 or 8 schools) and when it's played.
	events?: {
		name: string;
		size: 4 | 8;
		when?: CollegeEventWhen;
		// Where it's played (common/collegeSites.ts).
		site?: GameSite;
	}[];
	// Conference challenges, by the two conferences' keys (a built-in
	// abbreviation or the file's key), in either order.
	challenges?: { confs: [string, string]; name: string }[];
	// Showcases: the same four schools every season (built-in
	// abbreviations), two games on a neutral floor the same night, the
	// pairings in turn (collegeLevel/schedule.ts SHOWCASES, the game's own).
	showcases?: CollegeShowcase[];
	// The national tournament's sites, each round's (and the second one's
	// semifinals and final): by season ("2027"), and in turn from the pool
	// for the seasons not listed (common/collegeSites.ts).
	sites?: {
		seasons?: Record<string, NationalSites>;
		// (Its finals: the semifinals and title game's, one a season in turn.)
		pool?: NationalSites & { finals?: GameSite[] };
	};
};

// A season's national tournament sites: its opening round's; its first
// weekend's, the first half of them the first two nights' (each takes two
// four-team groups); each region's, in the regions' order; its semifinals
// and title game's; and the second tournament's last rounds'.
export type NationalSites = {
	opening?: GameSite[];
	first?: GameSite[];
	regional?: GameSite[];
	final?: GameSite;
	second?: GameSite;
};

export type CollegeShowcase = {
	name: string;
	schools: [string, string, string, string];
	// The Tuesday of the second week, or the last Saturday before Christmas.
	when: "nov" | "dec";
	// Where, season by season in turn.
	sites?: GameSite[];
	// A season's own pairings (by season, "2027": two pairs of the
	// abbreviations), where a real field changes (a school in for another)
	// or doesn't go by the turn.
	seasons?: Record<string, [string, string][]>;
};

export const TOURNEY_KEY_OF_KIND = {
	ncaa: "national",
	nit: "second",
	confTourney: "conf",
	event: "event",
} as const;

const NATIONAL_ROUNDS = [
	"National Championship",
	"National Semifinal",
	"Regional Final",
	"Regional Semifinal",
	"Second Round",
	"First Round",
	"Opening Round",
];
const LAST_ROUNDS = ["Championship", "Semifinal", "Quarterfinal"];
const EARLY_ROUNDS = ["First Round", "Second Round", "Third Round"];

// A round's name, by how far from its tournament's last round it is (0 the
// last) out of `numRounds`.
export const collegeRoundName = (
	kind: keyof typeof TOURNEY_KEY_OF_KIND,
	fromLast: number,
	numRounds: number,
	names: CollegeTourneyNames | undefined,
	{ bug = false }: { bug?: boolean } = {},
) => {
	const key = TOURNEY_KEY_OF_KIND[kind];
	const own =
		(bug ? names?.bugRounds?.[key]?.[fromLast] : undefined) ||
		names?.rounds?.[key]?.[fromLast];
	if (own) {
		return own;
	}
	if (kind === "ncaa") {
		return NATIONAL_ROUNDS[fromLast] ?? NATIONAL_ROUNDS.at(-1)!;
	}
	const fromFirst = numRounds - 1 - fromLast;
	return (
		LAST_ROUNDS[fromLast] ?? EARLY_ROUNDS[fromFirst] ?? `Round ${fromFirst + 1}`
	);
};

// An early-season event's placing game for `place` ("3rd Place").
export const placingName = (place: number) =>
	`${place}${place === 1 ? "st" : place === 2 ? "nd" : place === 3 ? "rd" : "th"} Place`;

// The national tournament's regions.
export const collegeRegionNames = (names: CollegeTourneyNames | undefined) =>
	names?.regions?.length === REGION_NAMES.length ? names.regions : REGION_NAMES;

// A conference's tournament.
export const confTourneyName = (conf: Pick<CollegeConf, "name" | "tourney">) =>
	conf.tourney || `${conf.name} Tournament`;

// The score bug strip's line: a file's template, else "{name} · {round}"
// (an empty piece and what's around it dropped).
export const collegeBugText = (
	template: string | undefined,
	parts: { name: string; region?: string; round?: string },
) => {
	const text = (template || "{name} · {round}").replace(
		/{(name|region|round)}/g,
		(_, key: keyof typeof parts) => parts[key] ?? "",
	);
	return text
		.split(" · ")
		.map((piece) => piece.replace(/\s+/g, " ").trim())
		.filter((piece) => piece !== "")
		.join(" · ");
};

// The national tournament page's tabs for its opening round and its last
// two rounds.
export const nationalTabNames = (names: CollegeTourneyNames | undefined) => ({
	opening: collegeRoundName("ncaa", 6, 7, names),
	semifinals: names?.rounds?.national?.[1] || "Semifinals",
});

// A TOURNAMENT GAME, as everything that labels one says it (the Daily
// Schedule's cards, the scores bar, the box score, the live game's header,
// the broadcast's strip): its tournament, the national tournament's region,
// its round (an event's placing game its place), and each side's seed by
// tid where the tournament is seeded for all to see (not an early-season
// event's).
export type CollegeTourneyGame = {
	kind: CollegePlayoffSeries["college"]["kind"];
	name: string;
	region?: string;
	round: string;
	// The rounds after it, and what the next one is called (not a placing
	// game's).
	left?: number;
	next?: string;
	// The round as the score bug's strip says it.
	bugRound: string;
	seeds?: Record<number, number>;
	// Its tournament's page, if not the national one's
	// (collegeTourneyPageOfRow).
	page?: string;
};

// Game `gid`, if it's one of this tournament's.
export const tourneyGameInRow = (
	row: CollegePlayoffSeries,
	gid: number,
	names: CollegeTourneyNames | undefined,
): CollegeTourneyGame | undefined => {
	const info = row.college;
	const numRounds = row.series.length;
	const page = collegeTourneyPageOfRow(row);
	const seedsOf = (m: CollegePlayoffSeries["series"][number][number]) => {
		if (info.kind === "event") {
			return undefined;
		}
		const seeds: Record<number, number> = {};
		for (const t of [m.home, m.away]) {
			if (t && t.tid >= 0 && t.seed > 0) {
				seeds[t.tid] = t.seed;
			}
		}
		return Object.keys(seeds).length > 0 ? seeds : undefined;
	};
	for (const [r, round] of row.series.entries()) {
		const i = round.findIndex((m) => m.gids?.includes(gid));
		if (i < 0) {
			continue;
		}
		let region: string | undefined;
		if (info.kind === "ncaa" && info.regions) {
			// Round 0's 64 places and the rounds of 64 to 8, region by region
			// down the bracket.
			const perRegion = r === 0 ? 16 : 8 / 2 ** (r - 1);
			if (perRegion >= 1) {
				region = info.regions[REGIONS_DOWN[Math.floor(i / perRegion)]!];
			}
		}
		const fromLast = numRounds - 1 - r;
		const out: CollegeTourneyGame = {
			kind: info.kind,
			name: info.name,
			round: collegeRoundName(info.kind, fromLast, numRounds, names),
			bugRound: collegeRoundName(info.kind, fromLast, numRounds, names, {
				bug: true,
			}),
			left: fromLast,
			...(fromLast > 0
				? {
						next: collegeRoundName(info.kind, fromLast - 1, numRounds, names),
					}
				: {}),
		};
		if (region !== undefined) {
			out.region = region;
		}
		const seeds = seedsOf(round[i]!);
		if (seeds) {
			out.seeds = seeds;
		}
		if (page !== undefined) {
			out.page = page;
		}
		return out;
	}
	// An event's placing games: the last round's for 3rd, 5th, 7th place,
	// earlier ones consolation games.
	for (const [r, round] of (info.placing ?? []).entries()) {
		const i = round.findIndex((m) => m.gids?.includes(gid));
		if (i < 0) {
			continue;
		}
		const place = r === numRounds - 1 ? placingName(3 + 2 * i) : "Consolation";
		return {
			kind: info.kind,
			name: info.name,
			round: place,
			bugRound: place,
			...(page !== undefined ? { page } : {}),
		};
	}
	return undefined;
};

// Every game of a season's tournaments, by gid.
export const tourneyGamesOfRows = (
	rows: readonly CollegePlayoffSeries[],
	names: CollegeTourneyNames | undefined,
) => {
	const out = new Map<number, CollegeTourneyGame>();
	for (const row of rows) {
		for (const rounds of [row.series, row.college.placing ?? []]) {
			for (const round of rounds) {
				for (const m of round) {
					for (const gid of m.gids ?? []) {
						const game = tourneyGameInRow(row, gid, names);
						if (game) {
							out.set(gid, game);
						}
					}
				}
			}
		}
	}
	return out;
};

// "NCAA Tournament · East · First Round", "SEC Tournament · Quarterfinals",
// "Maui Invitational · 3rd Place": the tournament, its region, the round.
export const tourneyGameLine = (game: CollegeTourneyGame) =>
	[game.name, game.region, game.round]
		.filter((x) => x !== undefined && x !== "")
		.join(" · ");

// What a tournament's MVP is given, as his own award list has it.
export const collegeMvpAwardName = (info: { kind: string; name: string }) =>
	info.kind === "ncaa"
		? `${info.name} Most Outstanding Player`
		: `${info.name} MVP`;
