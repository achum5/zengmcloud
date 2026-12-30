import { addDays, daysBetween, makeDate } from "./calendarDates.ts";
import { PLAYER } from "./constants.ts";
import type { LeagueUrlParts } from "../ui/router/types.ts";
import type { Recruit } from "./collegeTypes.ts";
import { schoolLogo } from "./collegeLogo.ts";
import type { GameAttributesLeague, SchoolInfo } from "./types.ts";

type TeamInfo = GameAttributesLeague["teamInfoCache"][number];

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

// Where a player fits on a roster: a guard, a forward or a center (of BBGM's
// in-between positions, GF a guard and FC a center).
export type PosGroup = "G" | "F" | "C";
export const posGroup = (pos: string): PosGroup =>
	pos.includes("C") ? "C" : pos.includes("G") ? "G" : "F";
// How many of each a full roster (13) carries.
export const POS_GROUP_SIZES: Record<PosGroup, number> = { G: 5, F: 5, C: 3 };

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

const PROVINCES: Record<string, string> = {
	Alberta: "AB",
	"British Columbia": "BC",
	Manitoba: "MB",
	"New Brunswick": "NB",
	"Newfoundland and Labrador": "NL",
	"Nova Scotia": "NS",
	Ontario: "ON",
	"Prince Edward Island": "PE",
	Quebec: "QC",
	Saskatchewan: "SK",
};

// A US state's or Canadian province's name for its letters ("Ontario" for
// "ON"), or undefined.
export const stateOrProvinceName = (abbrev: string) =>
	stateName(abbrev) ??
	Object.keys(PROVINCES).find((name) => PROVINCES[name] === abbrev);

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

// The school a side of a game is, if it is one: by its tid - or, in an
// exhibition game, whose sides are numbered 0 and 1, as the game says (`sid`).
export const schoolSideSid = (
	t: { tid?: unknown; sid?: unknown } | undefined,
): number | undefined =>
	typeof t?.sid === "number"
		? t.sid
		: typeof t?.tid === "number" && isSchoolTid(t.tid)
			? sidOfTid(t.tid)
			: undefined;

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

// The first season the schools played: when they arrived (collegeDraftFrom)
// or the first College History played (collegeFirstSeason), never before
// the league's own first.
export const firstCollegeSeasonOf = ({
	startingSeason,
	collegeDraftFrom,
	collegeFirstSeason,
}: {
	startingSeason: number;
	collegeDraftFrom?: number;
	collegeFirstSeason?: number;
}) =>
	Math.max(
		startingSeason,
		Math.min(collegeFirstSeason ?? Infinity, collegeDraftFrom ?? -Infinity),
	);

// A player no team has drafted yet: a draft prospect, or anyone at the
// college level (a school's player, a recruit, a transfer). His draft numbers
// (p.draft.ovr/pot/skills, the scouting report Draft History shows "At
// Draft") follow his ratings until a team takes him: player/develop.ts.
export const awaitsDraft = (tid: number) =>
	tid === PLAYER.UNDRAFTED || isCollegeTid(tid);

type DraftRatings = { ovr: number; pot: number; skills: string[] };

// Draft numbers from a row of his ratings: his latest, whether he still awaits
// the draft (followRatingsTillDrafted) or a team is taking him now
// (draft/selectPlayer.ts). Never his first: a player who went to school first
// has a row for each year there.
export const draftRatingsFrom = (row: DraftRatings): DraftRatings => ({
	ovr: row.ovr,
	pot: row.pot,
	skills: [...row.skills],
});

// Call it after anything that changes his latest row (player/develop.ts does).
export const followRatingsTillDrafted = (p: {
	tid: number;
	draft: DraftRatings;
	ratings: DraftRatings[];
}) => {
	if (awaitsDraft(p.tid)) {
		Object.assign(p.draft, draftRatingsFrom(p.ratings.at(-1)!));
	}
};

// Before version 109 a college player's draft numbers stayed as of the last
// time he was a prospect (out of high school, or when the league was made),
// however he grew at school; and before version 111 a pick set them back to
// his first season's. Who they belong to: anyone awaiting the draft or who
// left school for it. They come from his ratings as the draft took him: his
// latest row while he awaits it, else his last row of his draft year (or
// before). Returns whether they changed.
export const draftRatingsFromRows = (p: {
	tid: number;
	school?: { exit?: string };
	draft: { year: number; ovr: number; pot: number; skills: string[] };
	ratings: { season: number; ovr: number; pot: number; skills: string[] }[];
}) => {
	if (
		!p.school ||
		!(awaitsDraft(p.tid) || p.school.exit === "draft") ||
		!p.draft ||
		!Array.isArray(p.ratings)
	) {
		return false;
	}
	const row = awaitsDraft(p.tid)
		? p.ratings.at(-1)
		: p.ratings.findLast((r) => r.season <= p.draft.year);
	if (
		!row ||
		(p.draft.ovr === row.ovr &&
			p.draft.pot === row.pot &&
			JSON.stringify(p.draft.skills) === JSON.stringify(row.skills))
	) {
		return false;
	}
	Object.assign(p.draft, draftRatingsFrom(row));
	return true;
};

// The mark a build before version 111 leaves on a pick out of school: his
// first season's ratings as his draft numbers, though he has later ones from
// before the draft. (How a record from a shared league's room is known to
// need draftRatingsFromRows: nothing there says which build wrote it.)
export const draftedOffFirstRow = (p: {
	school?: { exit?: string };
	draft?: { year: number; ovr: number; pot: number };
	ratings?: { season: number; ovr: number; pot: number }[];
}) => {
	const first = p.ratings?.[0];
	return (
		p.school?.exit === "draft" &&
		p.draft !== undefined &&
		first !== undefined &&
		first.season < p.draft.year &&
		p.draft.ovr === first.ovr &&
		p.draft.pot === first.pot
	);
};

// A high schooler committed to a school when college arrived (a draft
// prospect too young for college then: collegeLevel/setup.ts
// convertMadeUpClasses), waiting to enroll: at the college level as a
// signee is, never recruited. (Before version 108 he waited as a draft
// prospect, PLAYER.UNDRAFTED: collegeLevel/setup.ts moveCommittedProspects.)
export const isCommittedHighSchooler = (p: {
	tid: number;
	school?: { exit?: string; recruited?: boolean };
	recruit?: unknown;
}) =>
	p.tid === PLAYER.COLLEGE &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.school.recruited &&
	!p.recruit;

// A league from before version 108 kept a high schooler committed to a
// school when college arrived (convertMadeUpClasses) as a draft prospect
// (PLAYER.UNDRAFTED, his College line his school's name) till he enrolled:
// a college player now, as a signee is. (Loading a league file:
// league/createStream.ts; a saved league: db/connectLeague.ts.)
export const isLegacyCommittedProspect = (
	p: {
		tid: number;
		school?: { exit?: string; year0: number };
		recruit?: unknown;
	},
	season: number,
) =>
	p.tid === PLAYER.UNDRAFTED &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 > season;

export const moveLegacyCommittedProspect = <
	T extends {
		tid: number;
		school?: { exit?: string; year0: number };
		recruit?: unknown;
		college: string;
	},
>(
	p: T,
	season: number,
) => {
	if (!isLegacyCommittedProspect(p, season)) {
		return false;
	}
	p.tid = PLAYER.COLLEGE;
	p.college = "";
	return true;
};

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

// A college game: two 20 minute halves (the pro math that goes by game
// length, such as pace and PER, uses this for schools).
export const COLLEGE_GAME_LENGTH = 40;

// The College Hall of Fame on a player's award list (collegeLevel/hallOfFame.ts).
export const COLLEGE_HOF_AWARD = "Inducted into the College Hall of Fame";

// A college award on a player's own list (collegeLevel/awards.ts
// collegePlayerAwardAs, postseason.ts MVPs) as the Awards column shows a pro's:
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

// News of the college level, the league its schools play in: an event about
// a school (its tids are schools'), logged with BBGM's own event types
// (signings are "freeAgent", draft moves "draft", feats "playerFeat"...).
// The pro league's pages leave it out, the college side's show only it.
export const isCollegeEvent = (event: { tids?: readonly number[] }) =>
	!!event.tids?.some(isSchoolTid);

// An older build logged the college level's news with types of its own
// ("collegeSigned"...) and no text. Since version 105 they're BBGM's types:
// a signing (a recruit's, or a transfer's from the school in its second tid)
// is a "freeAgent" event kept without its text, as the pros' are; the rest
// keep their payload, whose text util/collegeEventText.ts writes. Changed in
// place: the database upgrade, a league file's, a synced league's from a
// device that hasn't upgraded. Whether it was one.
const LEGACY_COLLEGE_EVENT_TYPES: Record<string, string> = {
	collegeSigned: "freeAgent",
	collegeTransfer: "freeAgent",
	collegeDeclared: "draft",
	collegeAward: "award",
	collegeFeat: "playerFeat",
	collegeHallOfFame: "hallOfFame",
};
export const upgradeLegacyCollegeEvent = (event: any) => {
	const type =
		typeof event?.type === "string"
			? LEGACY_COLLEGE_EVENT_TYPES[event.type]
			: undefined;
	if (type === undefined) {
		return false;
	}
	event.type = type;
	if (type === "freeAgent") {
		delete event.text;
		const { pos = "", stars, nil } = event.college ?? {};
		event.college = {
			pos,
			...(stars !== undefined ? { stars } : {}),
			...(nil ? { nil } : {}),
		};
	}
	return true;
};

// (Which game ids are college ones: see collegeGid.ts.)
export { COLLEGE_GID_MIN, isCollegeGid } from "./collegeGid.ts";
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

// A school as a player's College line names it, the way BBGM names a
// college ("Duke", "Georgia"): by its region, which is the school's own name
// in School Info ("Georgia", "UConn") and its town for a built-in school
// ("Athens") - never by its nickname alone, which many schools share
// ("Bulldogs": Georgia, Gonzaga, Yale, ...). Where another school has the
// same region (two built-in schools in one town), its nickname as well.
// undefined for a school that isn't there. `schools` by index (sid), as
// schoolInfoCache is.
export const collegeLineName = (
	schools: readonly ({ region: string; name: string } | undefined)[],
	index: number,
): string | undefined => {
	const s = schools[index];
	if (!s) {
		return undefined;
	}
	const region = s.region.trim();
	if (region === "") {
		return s.name;
	}
	const shared = schools.some(
		(other, i) => i !== index && other?.region.trim() === region,
	);
	return shared ? `${region} ${s.name}` : region;
};

// The schools as the pages know them by sid, as teamInfoCache is the pro
// teams by tid: names, conference and logo (its own, else its letter mark).
export const schoolInfoCacheOf = (
	schools: {
		sid: number;
		abbrev: string;
		region: string;
		name: string;
		cid: number;
		imgURL?: string;
		imgURLSmall?: string;
	}[],
) => {
	const out: SchoolInfo[] = [];
	for (const s of schools) {
		out[s.sid] = {
			abbrev: s.abbrev,
			region: s.region,
			name: s.name,
			cid: s.cid,
			imgURL: schoolLogo(s),
			imgURLSmall: s.imgURLSmall,
		};
	}
	return out;
};

// Any team by tid, a school's too (its tid is schoolTid(sid)): what a page
// showing games of either level reads names and logos from.
export const teamInfoByTid = (
	tid: number,
	caches: {
		teamInfoCache: readonly (TeamInfo | undefined)[];
		schoolInfoCache: readonly (SchoolInfo | undefined)[];
	},
): TeamInfo | SchoolInfo | undefined =>
	isSchoolTid(tid)
		? caches.schoolInfoCache[sidOfTid(tid)]
		: caches.teamInfoCache[tid];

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

// Weeks of Low priority it takes a school to scout a recruit exactly (High
// is 3 a week).
export const SCOUT_FULL = 12;

// How well a school has scouted a recruit, 0 to 1, and the error left in
// the ratings it sees.
export const scoutProgress = (rec: Recruit, sid: number | undefined) =>
	sid === undefined
		? 0
		: Math.min(1, (rec.coached?.[sid]?.scout ?? 0) / SCOUT_FULL);
export const shownFuzz = (rec: Recruit, sid: number | undefined) =>
	Math.round(rec.fuzz * (1 - scoutProgress(rec, sid)) * 10) / 10;

// A recruit (or a transfer in the portal) as the school `sid` has scouted
// him: his ratings row's fuzz is the error left in its scouting (shownFuzz).
// player.format shows every player through this, so the Recruiting page,
// his player page and the ratings popover show one set of numbers, each
// through BBGM's fuzzRating, as BBGM fuzzes a prospect by the one number on
// his row everywhere. (Before 2026-12-09 the Recruiting page added the fuzz
// itself, so in a shared league, where BBGM shows true ratings, it showed
// different ones than his player page.) Anyone else comes back as he is.
export const asScoutedBy = <
	P extends { recruit?: Recruit; ratings: { fuzz: number }[] },
>(
	p: P,
	sid: number | undefined,
): P => {
	if (!p.recruit || p.ratings.length === 0) {
		return p;
	}
	const fuzz = shownFuzz(p.recruit, sid);
	const i = p.ratings.length - 1;
	if (p.ratings[i]!.fuzz === fuzz) {
		return p;
	}
	return {
		...p,
		ratings: p.ratings.map((r, j) => (j === i ? { ...r, fuzz } : r)),
	};
};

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
