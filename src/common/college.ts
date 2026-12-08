import { addDays, daysBetween, makeDate } from "./calendarDates.ts";
import { PLAYER } from "./constants.ts";
import type { LeagueUrlParts } from "../ui/router/types.ts";

// Class years for college leagues. Players get five seasons in five years
// (the NCAA's rule from 2027): freshman through fifth-year senior, no
// redshirts. A player's freshman season is stored as collegeYear0.

export const COLLEGE_CLASSES = ["FR", "SO", "JR", "SR", "5TH"] as const;
export const COLLEGE_SEASONS = COLLEGE_CLASSES.length;

export const collegeYear = (p: { collegeYear0?: number }, season: number) =>
	p.collegeYear0 === undefined ? undefined : season - p.collegeYear0 + 1;

export const collegeClassLabel = (
	p: { collegeYear0?: number },
	season: number,
) => {
	const year = collegeYear(p, season);
	if (year === undefined) {
		return "";
	}
	if (year < 1) {
		return "HS";
	}
	return COLLEGE_CLASSES[Math.min(year, COLLEGE_SEASONS) - 1]!;
};

// A player made in Create A Player at a school: his class from his age (19
// a freshman, 23 or older a fifth-year), counted from the college season
// coming up once this one's games are over.
export const createdPlayerYear0 = (
	bornYear: number,
	season: number,
	offseason: boolean,
) => {
	const collegeSeason = offseason ? season + 1 : season;
	const classIndex = Math.min(
		COLLEGE_SEASONS - 1,
		Math.max(0, collegeSeason - bornYear - 19),
	);
	return collegeSeason - classIndex;
};

// Last season he can play.
export const collegeFinalSeason = (p: { collegeYear0?: number }) =>
	p.collegeYear0 === undefined
		? undefined
		: p.collegeYear0 + COLLEGE_SEASONS - 1;

// Phase names where the college calendar differs from the pro one.
export const COLLEGE_PHASE_TEXT: Partial<Record<number, string>> = {
	4: "after playoffs",
	5: "after playoffs",
	6: "after playoffs",
	7: "retention",
	8: "offseason recruiting",
};

// Conference tournament progress, kept in game attributes while they run.
export type CollegeConfTourney = {
	season: number;
	// Seed order: alive[cid][0] is the top remaining seed.
	alive: Record<number, number[]>;
	champs: Record<number, number>;
	// [home, away, cid] for games scheduled but not yet resolved.
	pending: [number, number, number][];
};

// NCAA seeds: the field is seeded 1-64 overall, four teams per seed line.
export const collegeSeedLine = (overallSeed: number) =>
	Math.ceil(overallSeed / 4);

// A playoff seed as shown: the seed line in college, the seed otherwise.
export const displaySeed = (seed: number, college: boolean) =>
	college ? collegeSeedLine(seed) : seed;

// What a player looks for in a school. Every player weighs all of these, in
// his own proportions; his top three are shown.
export const COLLEGE_PRIORITIES = [
	"prestige",
	"winning",
	"proximity",
	"playingTime",
	"proPotential",
	"nil",
	"conference",
	"coachStability",
	"facilities",
] as const;
export type CollegePriority = (typeof COLLEGE_PRIORITIES)[number];

export const COLLEGE_PRIORITY_LABELS: Record<CollegePriority, string> = {
	prestige: "Prestige",
	winning: "Winning",
	proximity: "Close to home",
	playingTime: "Playing time",
	proPotential: "Pro potential",
	nil: "NIL",
	conference: "Conference",
	coachStability: "Coach stability",
	facilities: "Facilities",
};

// A player's personality, from high school on.
export type CollegeProfile = {
	weights: Record<CollegePriority, number>; // sums to 1
	// How many rounds of haggling he puts up with, 1-5.
	patience: number;
};

export const collegeTopPriorities = (profile: CollegeProfile, n = 3) =>
	[...COLLEGE_PRIORITIES]
		.sort((a, b) => profile.weights[b] - profile.weights[a])
		.slice(0, n);

// NIL talks between one player and one school.
export type CollegeTalks = {
	// Rounds of patience left. At 0 his counter is final.
	patience: number;
	// His standing counteroffer, thousands per year.
	counter?: number;
	// Ended talks with this school.
	walked?: true;
	// Interest permanently lost over lowball offers.
	penalty: number;
};

export type CollegePromiseType =
	| "starter"
	| "minutes"
	| "nilRaise"
	| "noPosition";

export const COLLEGE_PROMISE_LABELS: Record<CollegePromiseType, string> = {
	starter: "Starter",
	minutes: "Minutes",
	nilRaise: "NIL raise",
	noPosition: "No one at his position",
};

export type CollegePromise = {
	type: CollegePromiseType;
	tid: number;
	// The season it's for: his first season for a recruit, next season for a
	// returning player.
	season: number;
	// Minutes per game for "minutes"; the class (draft year) for "noPosition".
	value?: number;
	status?: "kept" | "broken";
};

// Recruiting state, kept on each high school recruit (and transfer portal
// player) while he is being recruited.
export type CollegeRecruiting = {
	stars: number; // 1-5
	rank: number; // national rank in his class
	// The NIL he's looking for, thousands per year. Schools only see a range.
	ask: number;
	askRange: [number, number];
	// Scouting error in his ovr/pot, shrinking as a school spends hours on him.
	fuzz: number;
	// Hours each school has spent on him in total, which is also how well it
	// has scouted him.
	scout: Record<number, number>;
	// Accumulated recruiting effort and resulting interest (0-100ish), only for
	// schools that have engaged.
	effort: Record<number, number>;
	interest: Record<number, number>;
	// Scholarship offers, with the agreed NIL (thousands per year).
	offers: Record<number, number>;
	talks: Record<number, CollegeTalks>;
	// Promises attached to a school's offer.
	promises: Record<number, CollegePromise[]>;
	visits: number[];
	// Hours per week user schools are spending on him.
	hours: Record<number, number>;
	committed?: number;
	// Days he's been recruited. Nobody decides right away.
	days?: number;
	// Transfer portal: the school he left.
	portalFrom?: number;
};

// The offseason for a returning player: his NIL renegotiation and whether
// he's thinking about the transfer portal.
export type CollegeRetention = {
	season: number;
	// NIL he wants next season, thousands per year, and the range schools see.
	demand: number;
	demandRange: [number, number];
	talks?: CollegeTalks;
	// Chance he enters the portal, 0-1, and the reasons behind it.
	risk: number;
	reasons: string[];
	// Settled for the year: new deal agreed (or nothing wanted).
	settled?: true;
};

// The user as coach of his school.
export type CollegeCoach = {
	tid: number;
	// First season at this school, and his contract's final season.
	start: number;
	exp: number;
	// Job offers after the season, from other schools.
	offers?: number[];
};

// A team's rank in the latest poll, if it's ranked.
export const pollRank = (
	polls: { season: number; weeks: number[][] } | undefined,
	season: number,
	tid: number,
) => {
	if (!polls || polls.season !== season) {
		return undefined;
	}
	const index = polls.weeks.at(-1)?.indexOf(tid) ?? -1;
	return index >= 0 ? index + 1 : undefined;
};

export type CollegePolls = {
	season: number;
	// Top 25 after each week (the first is the preseason poll), best first.
	weeks: number[][];
	// Game days since the last poll.
	days: number;
};

// The NIT: the best 32 teams left out of the NCAA tournament, single
// elimination alongside it.
export type CollegeNit = {
	season: number;
	// Seed order, best first.
	field: number[];
	alive: number[];
	pending: [number, number][];
	champ?: number;
};

// Points for a recruiting class: stars, counting a school's best signees most.
export const STAR_POINTS = [0, 5, 20, 40, 70, 100];

export const classPoints = (stars: number[]) =>
	[...stars]
		.sort((a, b) => b - a)
		.reduce((total, s, i) => total + STAR_POINTS[s]! * 0.9 ** i, 0);

export const RECRUITING_HOURS_PER_WEEK = 100;
export const RECRUITING_MAX_HOURS = 25;
export const RECRUITING_VISITS = 8;
// Hours of attention it takes to know a player's ratings exactly.
export const SCOUTING_HOURS_FULL = 50;

export const scoutingProgress = (rec: CollegeRecruiting, tid: number) =>
	Math.min(1, (rec.scout[tid] ?? 0) / SCOUTING_HOURS_FULL);

// A rating as a school sees it: a range that narrows to the true value as it
// scouts him.
export const scoutedRange = (
	value: number,
	fuzz: number,
	progress: number,
): [number, number] => {
	const center = value + fuzz * (1 - progress);
	const half = 6 * (1 - progress);
	return [Math.round(center - half), Math.round(center + half)];
};

// Yearly NIL budget (thousands) for a program of this prestige: about $12M at
// the top, under $1M at the bottom - always some room over what a program
// like it pays its returning players.
export const collegeNilBudget = (prestige: number, scale = 1) =>
	Math.round((scale * (450 + 300 * 1.037 ** prestige)) / 10) * 10;

const STATES: Record<string, string> = {
	Alabama: "AL",
	Alaska: "AK",
	Arizona: "AZ",
	Arkansas: "AR",
	California: "CA",
	Colorado: "CO",
	Connecticut: "CT",
	Delaware: "DE",
	"District of Columbia": "DC",
	Florida: "FL",
	Georgia: "GA",
	Hawaii: "HI",
	Idaho: "ID",
	Illinois: "IL",
	Indiana: "IN",
	Iowa: "IA",
	Kansas: "KS",
	Kentucky: "KY",
	Louisiana: "LA",
	Maine: "ME",
	Maryland: "MD",
	Massachusetts: "MA",
	Michigan: "MI",
	Minnesota: "MN",
	Mississippi: "MS",
	Missouri: "MO",
	Montana: "MT",
	Nebraska: "NE",
	Nevada: "NV",
	"New Hampshire": "NH",
	"New Jersey": "NJ",
	"New Mexico": "NM",
	"New York": "NY",
	"North Carolina": "NC",
	"North Dakota": "ND",
	Ohio: "OH",
	Oklahoma: "OK",
	Oregon: "OR",
	Pennsylvania: "PA",
	"Rhode Island": "RI",
	"South Carolina": "SC",
	"South Dakota": "SD",
	Tennessee: "TN",
	Texas: "TX",
	Utah: "UT",
	Vermont: "VT",
	Virginia: "VA",
	Washington: "WA",
	"West Virginia": "WV",
	Wisconsin: "WI",
	Wyoming: "WY",
};

// "Kentucky" for "KY" (undefined for anything else).
export const stateName = (abbrev: string) =>
	Object.keys(STATES).find((name) => STATES[name] === abbrev);

// Census divisions, for "close to home".
const REGIONS: string[][] = [
	["ME", "NH", "VT", "MA", "RI", "CT"],
	["NY", "NJ", "PA"],
	["OH", "IN", "IL", "MI", "WI"],
	["MN", "IA", "MO", "ND", "SD", "NE", "KS"],
	["DE", "MD", "DC", "VA", "WV", "NC", "SC", "GA", "FL"],
	["KY", "TN", "AL", "MS"],
	["AR", "LA", "OK", "TX"],
	["MT", "ID", "WY", "CO", "NM", "AZ", "UT", "NV"],
	["WA", "OR", "CA", "AK", "HI"],
];

// Two-letter home state for a US birthplace like "Texas, USA".
export const homeState = (bornLoc: string) => {
	const parts = bornLoc.split(", ");
	if (parts.at(-1) !== "USA" && parts.length > 1) {
		return undefined;
	}
	const name = parts.length > 1 ? parts.at(-2)! : parts[0]!;
	return STATES[name] ?? (name.length === 2 ? name : undefined);
};

export const sameRegion = (a: string, b: string) =>
	REGIONS.some((region) => region.includes(a) && region.includes(b));

// A college level game's calendar date (collegeLevel/schedule.ts counts its
// days from the pro opening night, about October 21).
export const collegeDayDate = (season: number, day: number) =>
	addDays(makeDate(season - 1, 10, 21), day - 1);
// And the college day of a date.
export const collegeDayOf = (season: number, date: string) =>
	daysBetween(makeDate(season - 1, 10, 21), date) + 1;

// A pro league's college level shows its schools on the pro pages (roster,
// box score, standings...) as if they were teams numbered from
// SCHOOL_TID_OFFSET: school 3 is "tid" 100003, in URLs "DUR_100003". GameSim
// already numbers them the same way.
export const SCHOOL_TID_OFFSET = 100000;
export const isSchoolTid = (tid: number) => tid >= SCHOOL_TID_OFFSET;
export const schoolTid = (sid: number) => SCHOOL_TID_OFFSET + sid;
export const sidOfTid = (tid: number) => tid - SCHOOL_TID_OFFSET;

// WHERE A COLLEGE PLAYER IS SAVED (conversion step 8, Alex 12-05: "exactly
// like BBGM"). A player on a school's roster has its tid, as a pro has his
// team's: playersByTid of a school tid is its roster. Everyone else at the
// college level is PLAYER.COLLEGE, the college's free agents: a high school
// senior being recruited, a signee who hasn't enrolled yet (his freshman
// season is next season), a transfer in the portal. Pro reads of the
// players store never see school tids (db/Cache.ts), as with schools'
// teamSeasons rows.
export const isCollegeTid = (tid: number) =>
	tid === PLAYER.COLLEGE || isSchoolTid(tid);

export const collegeTidOf = (
	p: {
		school?: { sid: number; year0: number; exit?: string };
		recruit?: unknown;
	},
	season: number,
) =>
	p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 <= season
		? schoolTid(p.school.sid)
		: PLAYER.COLLEGE;

// College standings are a page per conference: a conference's
// (/standings/<season>/college/conf_<cid>), or without one the page of the
// school being looked at.
export const collegeStandingsUrlParts = (
	season: number | "current",
	cid?: number,
) =>
	(cid !== undefined
		? ["standings", season, "college", `conf_${cid}`]
		: ["standings", season, "college"]) as LeagueUrlParts;

// A conference's schools in standings order, the order its tournament is
// seeded in (collegeLevel/postseason.ts makeConfTourney), each with its games
// back in conference play. As the real conferences break ties: conference
// win% (more conference wins first while schools have played different
// numbers), then between the schools still tied their games against each
// other, then their records against the schools above them in order from
// the top (a tie further down taken together), then overall win%, the
// rating (the NET's part: efficiency margin) and, the coin toss's part, the
// name. A tie broken into smaller ones starts again from the games against
// each other. Once a tournament is seeded, its seeds.
const winPct = (won: number, lost: number) =>
	won + lost > 0 ? won / (won + lost) : 0;
export type ConfTiebreak = {
	// Regular season games between two schools (by tid): [a won, a lost].
	h2h?: (a: number, b: number) => readonly [number, number] | undefined;
	// Higher is better.
	rating?: (tid: number) => number | undefined;
};
const EPS = 1e-9;
// Rows split into runs of equal `key` (higher first), in that order.
const splitBy = <T>(rows: T[], key: (row: T) => number) => {
	const keyed = rows
		.map((row) => ({ row, k: key(row) }))
		.sort((a, b) => b.k - a.k);
	const out: T[][] = [];
	let last = Infinity;
	for (const { row, k } of keyed) {
		if (out.length === 0 || last - k > EPS) {
			out.push([]);
		}
		out.at(-1)!.push(row);
		last = k;
	}
	return out;
};
export const orderConference = <
	T extends {
		won: number;
		lost: number;
		wonConf: number;
		lostConf: number;
		tid: number;
		confSeed?: number;
	},
>(
	rows: T[],
	regionOf: (sid: number) => string,
	{ h2h, rating }: ConfTiebreak = {},
) => {
	let sorted: T[];
	if (
		rows.length > 0 &&
		rows.every((row) => row.confSeed !== undefined) &&
		new Set(rows.map((row) => row.confSeed)).size === rows.length
	) {
		sorted = [...rows].sort((a, b) => a.confSeed! - b.confSeed!);
	} else {
		const coarse = splitBy(rows, (row) =>
			winPct(row.wonConf, row.lostConf),
		).flatMap((group) => splitBy(group, (row) => row.wonConf));
		// Record (as a win%) of `tid` against these schools, undefined with no
		// games.
		const recordVs = (tid: number, opps: readonly T[]) => {
			let won = 0;
			let lost = 0;
			for (const opp of opps) {
				const r = opp.tid === tid ? undefined : h2h?.(tid, opp.tid);
				if (r) {
					won += r[0];
					lost += r[1];
				}
			}
			return won + lost > 0 ? won / (won + lost) : undefined;
		};
		const last = (group: T[]) =>
			[...group].sort(
				(a, b) =>
					winPct(b.won, b.lost) - winPct(a.won, a.lost) ||
					(rating?.(b.tid) ?? 0) - (rating?.(a.tid) ?? 0) ||
					regionOf(sidOfTid(a.tid)).localeCompare(regionOf(sidOfTid(b.tid))) ||
					a.tid - b.tid,
			);
		// `above`: the schools placed above, best first; `below`: the ties
		// below, still together.
		const breakTie = (group: T[], above: T[], below: T[][]): T[] => {
			if (group.length <= 1) {
				return group;
			}
			const resolve = (parts: T[][]) => {
				const out: T[] = [];
				for (const [k, part] of parts.entries()) {
					out.push(
						...breakTie(
							part,
							[...above, ...out],
							[...parts.slice(k + 1), ...below],
						),
					);
				}
				return out;
			};
			// Against each other, then against the schools above in order and
			// the ties below (a step only counts once every school in the tie
			// has played).
			for (const opps of [group, ...above.map((row) => [row]), ...below]) {
				const records = new Map(
					group.map((row) => [row, recordVs(row.tid, opps)]),
				);
				if ([...records.values()].some((r) => r === undefined)) {
					continue;
				}
				const parts = splitBy(group, (row) => records.get(row)!);
				if (parts.length > 1) {
					return resolve(parts);
				}
			}
			return last(group);
		};
		sorted = [];
		for (const [i, group] of coarse.entries()) {
			sorted.push(...breakTie(group, [...sorted], coarse.slice(i + 1)));
		}
	}
	const leader = sorted.reduce<T | undefined>(
		(best, row) =>
			!best || row.wonConf - row.lostConf > best.wonConf - best.lostConf
				? row
				: best,
		undefined,
	);
	return sorted.map((row) => ({
		row,
		gb: leader
			? (leader.wonConf - row.wonConf + (row.lostConf - leader.lostConf)) / 2
			: 0,
	}));
};

// A college game: two 20 minute halves (the pro math that goes by game
// length, such as pace and PER, uses this for schools).
export const COLLEGE_GAME_LENGTH = 40;

// The college level's moves in the league's event log
// (collegeLevel/events.ts): only a school's pages list them.
// The College Hall of Fame on a player's award list (collegeLevel/hallOfFame.ts).
export const COLLEGE_HOF_AWARD = "Inducted into the College Hall of Fame";

// A college award on a player's own list (collegeLevel/awards.ts
// playerAwardTypes, postseason.ts MVPs) as the Awards column shows a pro's:
// the award's short name, with its team's number ("AA1") or, for one winner,
// "-1" (bold, as a pro MVP's). Undefined for anything else.
const COLLEGE_NATIONAL_SHORT: Record<string, string> = {
	"College Player of the Year": "POY",
	"College Defensive Player of the Year": "DPOY",
	"College Freshman of the Year": "FOY",
	"College Sixth Man of the Year": "SMOY",
	"College Most Improved Player": "MIP",
};
const COLLEGE_TEAM_SHORT: Record<string, string> = {
	"All-America": "AA",
	"College All-Defensive": "DEF",
	"All-Freshman": "AF",
};
const TEAM_ORDINALS = ["First", "Second", "Third", "Fourth", "Fifth"];
export const collegeAwardShort = (
	type: string,
): { text: string; winner: boolean } | undefined => {
	const national = COLLEGE_NATIONAL_SHORT[type];
	if (national) {
		return { text: `${national}-1`, winner: true };
	}
	const team = /^(\w+) Team (.+)$/.exec(type);
	if (team && COLLEGE_TEAM_SHORT[team[2]!]) {
		const i = TEAM_ORDINALS.indexOf(team[1]!);
		const number = i >= 0 ? i + 1 : Number.parseInt(team[1]!);
		return {
			text: `${COLLEGE_TEAM_SHORT[team[2]!]}${Number.isNaN(number) ? "" : number}`,
			winner: false,
		};
	}
	if (/^All-\S+ Team$/.test(type)) {
		return { text: "ALC", winner: false };
	}
	if (type.endsWith(" Player of the Year")) {
		return { text: "CPOY-1", winner: true };
	}
	if (type.endsWith(" Most Outstanding Player")) {
		return { text: "MOP", winner: true };
	}
	if (type.endsWith(" Tournament MVP")) {
		return { text: "CTMVP", winner: true };
	}
	if (type.endsWith(" MVP")) {
		return { text: "MVP", winner: false };
	}
};

export const isCollegeEvent = (event: { type: string }) =>
	event.type.startsWith("college");

// College game ids are season * 100000 + n; pro ids never get near. Both
// live in the games store; a season's college games come after its pro ones
// by gid, which is how pro code reads only its own (db/merged/games.ts).
export const COLLEGE_GID_MIN = 10_000_000;
export const isCollegeGid = (gid: number) => gid >= COLLEGE_GID_MIN;
// A season's college gids: from the first up to (not including) the next
// season's first.
export const collegeGidRange = (season: number): [number, number] => [
	season * 100000,
	(season + 1) * 100000,
];

// A college season's awards are a row of the pro awards store (pro Awards
// shape, school tids), keyed by the season plus this, the way a school's tid
// is its sid plus SCHOOL_TID_OFFSET: 2026's college awards are row 102026.
// Pro reads never see them (db/merged/awards.ts); college reads get them
// back with the real season.
export const COLLEGE_AWARDS_OFFSET = 100000;
export const collegeAwardsKey = (season: number) =>
	COLLEGE_AWARDS_OFFSET + season;
export const isCollegeAwardsRow = (row: { season: number }) =>
	row.season >= COLLEGE_AWARDS_OFFSET;
// A stored college row with its real season, and back.
export const collegeAwardsOfRow = <T extends { season: number }>(row: T): T =>
	isCollegeAwardsRow(row)
		? { ...row, season: row.season - COLLEGE_AWARDS_OFFSET }
		: row;
export const rowOfCollegeAwards = <T extends { season: number }>(row: T): T =>
	isCollegeAwardsRow(row)
		? row
		: { ...row, season: collegeAwardsKey(row.season) };

// A school in a URL, as a pro team's pages use "ATL_0".
export const schoolUrlPart = (s: { abbrev: string; sid: number }) =>
	`${s.abbrev}_${schoolTid(s.sid)}`;

export const schoolInfoCacheOf = (
	schools: {
		sid: number;
		abbrev: string;
		region: string;
		name: string;
		cid: number;
	}[],
) => {
	const out: { abbrev: string; region: string; name: string; cid: number }[] =
		[];
	for (const s of schools) {
		out[s.sid] = {
			abbrev: s.abbrev,
			region: s.region,
			name: s.name,
			cid: s.cid,
		};
	}
	return out;
};

// A college stat line is a row in the player's own stats (p.stats, as BBGM
// saves a pro's), its tid his school's. Pro code that adds up a career or
// reads "his latest row" reads the pro rows; the college pages read the
// school rows. (Same array back when he has no school rows.)
export type StatsLevel = "pro" | "college";
export const statsRowsAt = <T extends { tid: number }>(
	rows: T[],
	level: StatsLevel = "pro",
): T[] => {
	if (level === "pro" && !rows.some((row) => isSchoolTid(row.tid))) {
		return rows;
	}
	return rows.filter((row) => isSchoolTid(row.tid) === (level === "college"));
};
export const proStatsRows = <T extends { tid: number }>(rows: T[]) =>
	statsRowsAt(rows, "pro");
export const collegeStatsRows = <T extends { tid: number }>(rows: T[]) =>
	statsRowsAt(rows, "college");

// The player with only one level's rows in p.stats (the same player back
// when nothing is taken out).
export const atLevel = <P extends { stats: { tid: number }[] }>(
	p: P,
	level: StatsLevel = "pro",
): P => {
	const stats = statsRowsAt(p.stats, level);
	return stats === p.stats ? p : { ...p, stats };
};

// Where a pick falls, as a draft board says it ("late first round"), on a
// board of so many teams and rounds, read as on a 30-team one.
export const draftStockText = (
	pick: number,
	numTeams: number,
	numRounds: number,
) => {
	const teams = Math.max(1, numTeams);
	if (pick > teams * numRounds) {
		return "undrafted";
	}
	const pick30 = (pick * 30) / teams;
	if (pick30 <= 5) {
		return "top 5";
	}
	if (pick30 <= 14) {
		return "lottery";
	}
	if (pick30 <= 20) {
		return "mid first round";
	}
	if (pick30 <= 30) {
		return "late first round";
	}
	if (pick30 <= 45) {
		return "early second round";
	}
	return pick30 <= 60 ? "late second round" : "late rounds";
};

// A college player's chance of leaving for the draft as a whole percent,
// never rounded to a sure thing: 99.6% shows as >99, 0.3% as <1.
// The scouts' error in a college player's ratings (his ratings row's fuzz)
// after they've watched him play `seasons` seasons: smaller by sqrt(2) each
// one, as BBGM's draft prospects' shrinks each year their draft nears. A
// freshman is still a bit of a guess; a senior is well known. (Before
// 2026-12-08 it never shrank: a fifth-year was as much a guess as a
// freshman, and Draft Scouting's top rows were the most overrated.)
export const scoutedFuzz = (fuzz: number, seasons: number) =>
	fuzz * Math.SQRT1_2 ** Math.max(0, seasons);

// The seasons a player at school has been watched there, this one
// included (his class year).
export const seasonsWatched = (year0: number, season: number) =>
	Math.max(0, season - year0 + 1);

export const draftPct = (chance: number) => {
	const pct = chance * 100;
	if (pct > 99 && pct < 100) {
		return ">99";
	}
	if (pct > 0 && pct < 1) {
		return "<1";
	}
	return String(Math.round(pct));
};
