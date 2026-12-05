// The college level inside a pro league: its schools, seasons, schedule and
// box scores live in stores of their own (schools, schoolSeasons,
// collegeSchedule, collegeGames), so no pro screen or pro code path ever
// sees them. College players live in the normal players store with
// tid PLAYER.COLLEGE and their school in p.school (p.college stays the
// school name BBGM shows, set when he leaves for the pros).

import type {
	SchoolBudget,
	SchoolBudgetKey,
	SchoolExpenses,
	SchoolRevenues,
} from "./collegeBudget.ts";
import type { TeamRotation } from "./rotation.ts";

export type CollegeConf = {
	cid: number;
	name: string;
	abbrev: string;
	// 1 power, 2 high-major, 3 mid-major, 4 low-major.
	tier: 1 | 2 | 3 | 4;
	// Its logo (Manage Confs), if it has one.
	imgURL?: string;
	// Deleted in Manage Confs: kept only so past seasons' standings and
	// events can still name it. No school is in it.
	retired?: true;
};

export type School = {
	sid: number;
	cid: number;
	region: string;
	name: string;
	abbrev: string;
	colors: [string, string, string];
	state: string;
	// 1 to 100. Moves with winning, money and the school itself.
	prestige: number;
	// Where its prestige started, the program's history, which it is pulled
	// back toward (collegeLevel/prestige.ts). Set the first time it moves.
	prestigeHistory?: number;
	facilities: number;
	pop: number;
	stadiumCapacity: number;
	// Its logo (School Info's, schoolInfo.ts); the built-in letter mark if
	// none (collegeLogo.ts).
	imgURL?: string;
	imgURLSmall?: string;
	// A school someone coaches: its recruiting this season (recruiting.ts),
	// and its transfer portal board (portal.ts).
	recruiting?: SchoolRecruiting;
	portal?: SchoolRecruiting;
	// Its coach's lineup (pids, starters first) unless it's kept auto
	// sorted, and playing time settings by pid (collegeLevel/lineup.ts).
	lineup?: number[];
	playingTime?: Record<number, number>;
	// Its coach's rotation plan (the Rotation page, common/rotation.ts),
	// followed when the league runs rotation plans.
	rotation?: TeamRotation;
	// How much its recruits believe its promises (0.3-1, 1 if unset),
	// lowered by broken ones (collegeLevel/promises.ts).
	promiseTrust?: number;
	// The athletic director's grades of its last seasons, oldest first (up
	// to 3): winning more than a program like it should moves its NIL
	// budget (collegeLevel/athleticDirector.ts).
	adGrades?: AdGrade[];
	// Expense levels and ticket price (common/collegeBudget.ts). Computer
	// schools' are set each season from their size; a coach sets his own
	// (auto ticket price unless autoTicketPrice is false).
	budget?: SchoolBudget;
	autoTicketPrice?: boolean;
};

export type AdGrade = {
	season: number;
	// Win% and postseason over (+) or under (-) what's expected of a program
	// of its prestige, and the season's grade from them.
	wins: number;
	postseason: number;
	// Profit over or under (thousands), when the league has its Budget on.
	money?: number;
	grade: number;
};

// Keyed by `${season}-${sid}`, not an auto-incremented number, so rows made
// on two synced devices can never collide.
export type SchoolSeason = {
	rid: string;
	sid: number;
	season: number;
	// The coach's note on the season (school roster page, Notes page).
	note?: string;
	noteBool?: 1;
	cid: number;
	gp: number;
	won: number;
	lost: number;
	wonConf: number;
	lostConf: number;
	wonHome: number;
	lostHome: number;
	wonAway: number;
	lostAway: number;
	pts: number;
	oppPts: number;
	streak: number;
	// Prestige as the season started.
	prestige: number;
	// Seed in the national tournament, undefined if not in it.
	seed?: number;
	// Rounds won in the national tournament (-1 not in it, 0 in the field;
	// the opening round doesn't count: 6 is the champion).
	tourneyRoundsWon: number;
	// Its region in the national tournament, and how its opening round game
	// went if it started there.
	tourneyRegion?: number;
	tourneyOpening?: "won" | "lost";
	// Seed and rounds won in the second tournament (collegeSecondTourneyName),
	// if it played in it (5 is the champion of 32).
	secondSeed?: number;
	secondRoundsWon?: number;
	// Won its conference tournament, or an early-season event (its name).
	confTourneyWon?: true;
	eventWon?: string;
	confTourneyRoundsWon: number;
	// Seed in its conference tournament (set when the bracket is made).
	confSeed?: number;
	// Last poll rank this season, undefined if unranked.
	rank?: number;
	// NIL budget and payroll (thousands) as the season started, for the
	// Finances page's charts. Not on rows from before they were kept.
	nilBudget?: number;
	nilPayroll?: number;
	// Money this season (common/collegeBudget.ts), thousands; cash carries
	// over from season to season. expenseLevels are summed over the games
	// that paid them (games), for the 3-season average levels. Not on rows
	// from before they were kept.
	revenues?: SchoolRevenues;
	expenses?: SchoolExpenses;
	expenseLevels?: Record<SchoolBudgetKey, number> & { games: number };
	cash?: number;
	att?: number;
	gpHome?: number;
	// Season totals, COLLEGE_TEAM_STATS in order: the school's and its
	// opponents', and overtime periods played (for the Team Stats page). Not
	// on rows from seasons that started before they were kept.
	stats?: number[];
	oppStats?: number[];
	overtimes?: number;
	// Head-to-head against each opponent, by its sid: [won, lost, pts,
	// oppPts], regular season (h2h) and postseason games (h2hPost). Not on
	// rows from seasons that started before they were kept: those come from
	// the box scores still kept.
	h2h?: Record<number, number[]>;
	h2hPost?: Record<number, number[]>;
};

// The season's Top 25 polls (collegeLevel/polls.ts), oldest first. Week 0 is
// the preseason poll. A school's latest rank is also on its SchoolSeason.
export type SchoolPolls = {
	season: number;
	weeks: {
		// College day of the season it came out after.
		day: number;
		// Ranked 1 to 25.
		sids: number[];
		// After the regular season.
		final?: true;
	}[];
};

// "event": an early-season tournament (neutral site, non-conference).
export type CollegeGameKind =
	| "reg"
	| "conf"
	| "event"
	| "confTourney"
	| "ncaa"
	| "nit";

// The postseason's games (conference tournaments and the two national
// ones), the pros' "playoffs" on the pages that split them out.
export const COLLEGE_POSTSEASON_KINDS: ReadonlySet<CollegeGameKind> = new Set([
	"confTourney",
	"ncaa",
	"nit",
]);

// THE POSTSEASON (collegeLevel/postseason.ts): early-season events,
// conference tournaments and the national tournament, each a bracket of
// single games. A slot holds a school once it's known: set from the start,
// or the winner (or loser, for an event's placing games) of an earlier game.
export type BracketSlot = {
	sid?: number;
	// Seed in this bracket (1 best). In the national tournament, the seed
	// line (1-16).
	seed?: number;
	from?: { round: number; game: number; take: "W" | "L" };
};

export type BracketGame = {
	slots: [BracketSlot, BracketSlot];
	day: number;
	// Once scheduled.
	gid?: number;
	// Once played.
	winner?: number;
	pts?: [number, number];
	// The national tournament's region (index into its regions), or an
	// event's placing game ("Final", "3rd place", ...).
	region?: number;
	label?: string;
};

export type CollegeBracket = {
	// "event-3", "conf-12", "national", "second".
	id: string;
	kind: "event" | "confTourney" | "ncaa" | "nit";
	name: string;
	cid?: number;
	regions?: string[];
	// Game i of a round is fed by the games its slots name.
	rounds: BracketGame[][];
	champion?: number;
	mvp?: { pid: number; name: string; sid: number };
};

export type CollegePostseason = {
	season: number;
	brackets: CollegeBracket[];
	// The next game id for a game made once the teams are known.
	nextGid: number;
};

export type CollegeScheduleGame = {
	gid: number;
	// College day of the season, 1-based. Several can fall on one pro day.
	day: number;
	homeSid: number;
	awaySid: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
};

// Box scores are stored compact - about 6,000 games a season, kept a few
// seasons and sent to every device in a shared league - as rows of numbers
// in a fixed order. Read them with collegeBox.ts (decodeBoxTeam).
export const COLLEGE_BOX_STATS = [
	"gs",
	"min",
	"pts",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"tov",
	"stl",
	"blk",
	"pf",
] as const;
export const COLLEGE_TEAM_STATS = COLLEGE_BOX_STATS.filter(
	(key) => key !== "gs" && key !== "min",
) as Exclude<(typeof COLLEGE_BOX_STATS)[number], "gs" | "min">[];

export type CollegeBoxStat = (typeof COLLEGE_BOX_STATS)[number];
export type CollegeTeamStat = (typeof COLLEGE_TEAM_STATS)[number];

// [pid, name, pos, ...COLLEGE_BOX_STATS], then the injury he got in this
// game, if any.
export type CollegeBoxPlayerRow = [
	number,
	string,
	string,
	...(number | string)[],
];

export type CollegeBoxTeam = {
	sid: number;
	pts: number;
	ptsQtrs: number[];
	// COLLEGE_TEAM_STATS in order.
	stats: number[];
	// Absent in slim box scores.
	players?: CollegeBoxPlayerRow[];
	// The school's record after the game (games from before 12-05 have none).
	won?: number;
	lost?: number;
};

// A box score line read back (decodeBoxPlayer).
export type CollegeBoxPlayer = {
	pid: number;
	name: string;
	pos: string;
	injury?: string;
} & Record<CollegeBoxStat, number>;

export type CollegeGame = {
	gid: number;
	season: number;
	day: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
	overtimes: number;
	// Home first.
	teams: [CollegeBoxTeam, CollegeBoxTeam];
	won: { sid: number; pts: number };
	lost: { sid: number; pts: number };
	// Only with full box scores (the players' lines kept).
	flow?: CollegeGameFlow;
	// A note on the game (box score, Notes page).
	note?: string;
	noteBool?: 1;
};

// When it all happened and who was on the floor, packed as a pro game keeps
// it (writeGameStats.ts, gameShifts.ts, gameTimeline.ts): the box score's
// lead chart, rotation, fives and on/off, and the school's Lineups page.
export type CollegeGameFlow = {
	numPlayersOnCourt: number;
	shifts?: number[];
	shiftSecs?: number[];
	onFloor?: number[];
	stints?: number[];
	scoring?: number[];
	scorers?: number[];
	periodEnds?: number[];
	// Per player who played, both teams: `pid, pm, ba` (the box score's +/-
	// and blocks against, not in the compact lines).
	pmBa?: number[];
};

// One season of a player's college stats (regular season and postseason
// together, like a college stat line). A store of its own rather than on the
// player, so a night of college games rewrites small rows, not whole players.
// Keyed by `${season}-${pid}` (see SchoolSeason).
export type CollegeStatsRow = {
	rid: string;
	pid: number;
	season: number;
	sid: number;
	gp: number;
	// COLLEGE_BOX_STATS totals, in order (compact, like box scores: about
	// 5,000 rows a season, kept forever). Read with collegeBox.ts
	// (decodeStatsRow).
	stats: number[];
};

export type PlayerSchool = {
	sid: number;
	// Season of his first college season (freshman year).
	year0: number;
	stars?: number;
	// Signed out of high school through recruiting (recruiting.ts).
	recruited?: true;
	// NIL a year (thousands) on his one-year deal: what he's paid this
	// season, or next season's once he's agreed to come back (stay.ts).
	nil?: number;
	// What each of his college seasons paid (collegeLevel/season.ts, at the
	// start of the season), oldest first: his player page's NIL box, as a
	// pro's Salaries.
	paid?: { season: number; sid: number; nil: number }[];
	// Schools he left through the transfer portal, oldest first (portal.ts).
	from?: number[];
	// His first season at this school, if he transferred in.
	joined?: number;
	// How his college career ended, once it has.
	exit?: "graduated" | "draft" | "transfer" | "quit";
	// Retired without reaching the pros: the season he dies, drawn when he
	// left (collegeLevel/deaths.ts), so the draft's yearly walk over retired
	// players never has to read him.
	deathYear?: number;
};

// RECRUITING (collegeLevel/recruiting.ts). Each high school senior carries a
// Recruit while his class is being recruited; schools someone coaches keep
// their target list on the school.

// What a recruit cares about, weights summing to 1.
export const RECRUIT_WANTS = [
	"prestige",
	"winning",
	"home",
	"playingTime",
	"nil",
] as const;
export type RecruitWant = (typeof RECRUIT_WANTS)[number];

// 1 Low, 2 Medium, 3 High.
export type RecruitPriority = 1 | 2 | 3;

export type RecruitPromise = "starter" | "minutes";

// A school after him. A computer school's interest grows by `rate` a week
// from the start; a coached school's by its coach's effort.
export type RecruitSuitor = {
	sid: number;
	// How well the school fits what he wants, before anyone recruits him.
	fit: number;
	rate: number;
	// Had him on an official visit.
	visit?: true;
};

// A coached school's work on him.
export type RecruitCoached = {
	// Effort put in so far, and how well the school has scouted him
	// (SCOUT_FULL is exact).
	effort: number;
	scout: number;
	// Scholarship offer: NIL a year (thousands, 0 for none) and a promise.
	offer?: number;
	promise?: RecruitPromise;
	// The week of his official visit there.
	visitWeek?: number;
};

export type Recruit = {
	// The season he's recruited in (he enrolls the next one).
	season: number;
	// Class rank and stars, as the recruiting services see him.
	rank: number;
	stars: number;
	wants: Record<RecruitWant, number>;
	// NIL a year he's looking for, thousands.
	ask: number;
	// Error in his ovr/pot as an unscouted school sees them.
	fuzz: number;
	// The week he's ready to commit.
	ready: number;
	suitors: RecruitSuitor[];
	// In the transfer portal (portal.ts): the school he's leaving. Absent for
	// a high school senior.
	transfer?: { fromSid: number };
	// Coached schools' work, by sid.
	coached?: Record<number, RecruitCoached>;
	committed?: number;
};

// STAY OR LEAVE (collegeLevel/stay.ts): a returning player's decision after
// the season, like a pro's on BBGM's re-sign screen: a one-year NIL deal he
// asks for, and how likely he is to come back if he gets it.
export type CollegeStay = {
	season: number;
	// NIL a year he asks for next season (thousands).
	ask: number;
	// Chance he leaves even at his ask, and why.
	risk: number;
	reasons: string[];
	// The same, each with what it adds to his chance of leaving.
	why?: { text: string; risk: number }[];
	// Fixed when the screen opens: he comes back if it's under his
	// willingness at the offer (so asking again can't reroll him).
	roll: number;
	// Declared for the draft: he goes unless he's talked out of it.
	declared?: true;
	// What his school did: paid him (NIL), or let him go.
	offer?: number;
	walk?: true;
	// His answer to the offer.
	answer?: "yes" | "no";
};

export type SchoolRecruiting = {
	season: number;
	targets: { pid: number; priority: RecruitPriority }[];
	// Recruits like a computer school.
	auto?: boolean;
	// Recent weeks' news, newest first.
	digest: { week: number; lines: string[] }[];
};
