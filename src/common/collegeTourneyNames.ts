import type { CollegeConf } from "./collegeTypes.ts";
import { REGION_NAMES } from "./collegePlayoffSeries.ts";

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
	events?: { name: string; size: 4 | 8; when?: CollegeEventWhen }[];
	// Conference challenges, by the two conferences' keys (a built-in
	// abbreviation or the file's key), in either order.
	challenges?: { confs: [string, string]; name: string }[];
	// Showcases: the same four schools every season (built-in
	// abbreviations), two games on a neutral floor the same night, the
	// pairings in turn (collegeLevel/schedule.ts SHOWCASES, the game's own).
	showcases?: CollegeShowcase[];
};

export type CollegeShowcase = {
	name: string;
	schools: [string, string, string, string];
	// The Tuesday of the second week, or the last Saturday before Christmas.
	when: "nov" | "dec";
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
