// The college level inside a pro league: its schools are rows of the pro
// teams store (School below); its schedule is rows of the pro schedule store
// (CollegeScheduleGame below), its seasons pro team seasons (SchoolSeason below) and its box scores pro games in the games
// store (CollegeGame below). College players live in the normal players store with
// tid PLAYER.COLLEGE and their school in p.school (p.college stays the
// school name BBGM shows, set when he leaves for the pros).

import type {
	SchoolBudget,
	SchoolBudgetKey,
	SchoolExpenses,
	SchoolRevenues,
} from "./collegeBudget.ts";
import type {
	Game,
	GameSite,
	SchoolArena,
	ScheduleGame,
	Team,
	TeamSeason,
	VenueName,
} from "./types.ts";
import type { TeamLocation } from "./teamLocation.ts";

export type CollegeConf = {
	cid: number;
	name: string;
	abbrev: string;
	// 1 power, 2 high-major, 3 mid-major, 4 low-major.
	tier: 1 | 2 | 3 | 4;
	// Its logo (Manage Confs), if it has one.
	imgURL?: string;
	// Its tournament's name, if not "<name> Tournament" (a School Info
	// file's, common/collegeTourneyNames.ts).
	tourney?: string;
	// Where its tournament's neutral rounds are played (a School Info file's;
	// else the game picks a city - common/collegeSites.ts).
	tourneySite?: GameSite;
	// Its own site season by season ("2026": a School Info file's, where its
	// tournament moves or has a real floor that year), before tourneySite.
	tourneySites?: Record<string, GameSite>;
	// Added by a School Info file: its key there, so pressing Apply Team
	// Info again finds it.
	key?: string;
	// Deleted in Manage Confs: kept only so past seasons' standings and
	// events can still name it. No school is in it.
	retired?: true;
};

// A SCHOOL IS A PRO TEAM ROW (version 102): a row of the teams store, tid =
// its school tid (common/college.ts schoolTid), with every field a pro
// team's row has (did = cid: no divisions in college) and the college's own
// below. Pro code reads pro rows only (db/Cache.ts SCHOOL: teams.getAll,
// numTeams and teamInfoCache are the pro teams); idb.cache.schools reads
// and writes the schools' rows by sid. Before version 102 schools had a
// store of their own (schools, keyed by sid), turned into rows by
// common/collegeSchoolRow.ts.
export type School = Omit<
	Team,
	"prestige" | "state" | "budget" | "keepRosterSorted"
> & {
	// The school's own number: tid is schoolTid(sid).
	sid: number;
	state: string;
	// Its home town, for travel: saved with its coordinates, as most of
	// them aren't cities a pro team can be put in. Built-in schools' own town
	// if unset (collegeTowns.ts schoolLocation).
	location?: TeamLocation;
	// 1 to 100. Moves with winning, money and the school itself.
	prestige: number;
	// Where its prestige started, the program's history, which it is pulled
	// back toward (collegeLevel/prestige.ts). Set the first time it moves.
	prestigeHistory?: number;
	facilities: number;
	// Its own building, from School Info (see SchoolArena): otherwise the
	// game's neutral one its seats put it in.
	arena?: SchoolArena;
	// Its home floor's building as broadcasts name it, and the town they
	// put it in ("Sandy & John Black Pavilion", "Oxford", "MS"), from School
	// Info: a network's lead-in writes it (court3d/LeadInBar.tsx).
	venue?: VenueName;
	// Its logo (School Info's, schoolInfo.ts) in imgURL; the built-in letter
	// mark if none (collegeLogo.ts).
	// A school someone coaches: its recruiting this season (recruiting.ts),
	// and its transfer portal board (portal.ts).
	recruiting?: SchoolRecruiting;
	portal?: SchoolRecruiting;
	// Its coach keeps its roster sorted, as a pro team's keepRosterSorted;
	// the lineup itself is each player's rosterOrder and ptModifier, as BBGM
	// saves a team's (collegeLevel/lineup.ts; on the school as
	// lineup/playingTime before version 101, collegeLineup.ts). Unset only
	// on an old school whose lineup hasn't been moved yet.
	keepRosterSorted?: boolean;
	// (Its coach's rotation plan is rotation, as a pro team's: the Rotation
	// page, common/rotation.ts, followed when the league runs rotation plans.)
	// How much its recruits believe its promises (0.3-1, 1 if unset),
	// lowered by broken ones (collegeLevel/promises.ts).
	promiseTrust?: number;
	// The athletic director's grades of its last seasons, oldest first (up
	// to 3): winning more than a program like it should moves its NIL
	// budget (collegeLevel/athleticDirector.ts).
	adGrades?: AdGrade[];
	// A school someone coaches: the season its athletic director starts
	// judging him (BBGM's gracePeriodEnd, collegeLevel/carousel.ts).
	gracePeriodEnd?: number;
	// The school its coach left for this job, and when: that offseason his
	// old players and recruits know him (collegeLevel/coachMove.ts).
	coachFrom?: { season: number; sid: number };
	// Expense levels and ticket price (common/collegeBudget.ts), a pro
	// team's budget's. Computer schools' are set each season from their
	// size; a coach sets his own (auto ticket price unless autoTicketPrice is
	// false).
	budget: SchoolBudget;
};

// The fields a school had in its own store (before version 102); the rest
// of its team row is filled in by common/collegeSchoolRow.ts.
export type SchoolFields = Omit<
	School,
	| "tid"
	| "did"
	| "budget"
	| "initialBudget"
	| "strategy"
	| "adjustForInflation"
	| "disabled"
	| "playThroughInjuries"
> &
	Partial<
		Pick<
			School,
			| "tid"
			| "did"
			| "budget"
			| "initialBudget"
			| "strategy"
			| "adjustForInflation"
			| "disabled"
			| "playThroughInjuries"
		>
	>;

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

// A SCHOOL'S SEASON IS A PRO TEAM SEASON ROW (teamSeasons, tid = its school
// tid, schoolTid), made by the pro maker (team.genSeasonRow) and saved
// exactly as a pro team's; its season's team stats are pro teamStats rows
// (regular season, and postseason as the playoffs row) written with the pro
// writer's math. Only the college's own things are added (below the pro
// fields) or named for college: playoffRoundsWon is its national tournament
// (-1 not in it, 0 in the field, the opening round doesn't count: 6 is the
// champion), won/lost count postseason games as college records do (so
// games played = won + lost), and its money has the school budget's parts
// (common/collegeBudget.ts, thousands; expenses.nil is the roster's NIL).
// Pro code reads pro rows only (db/Cache.ts SCHOOL, db/merged/teamSeasons.ts).
export type SchoolSeason = Omit<
	TeamSeason,
	"revenues" | "expenses" | "expenseLevels"
> & {
	revenues: SchoolRevenues;
	expenses: SchoolExpenses;
	// Summed over the games that paid them (games), for the 3-season average
	// levels.
	expenseLevels: Record<SchoolBudgetKey, number> & { games: number };
	// Prestige as the season started.
	prestige: number;
	// Seed in the national tournament, undefined if not in it.
	seed?: number;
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
	// A coached school's: the class it signed on this season's signing day,
	// best first, and its rank in the country (Coach History).
	signed?: { rank: number; stars: number[] };
	// Efficiency ratings (collegeLevel/efficiency.ts): the preseason rating
	// (offense/defense per 100 against the average, tempo as a share of it,
	// with last season's averages), and the final ratings once the season
	// is over.
	effPrior?: {
		o: number;
		d: number;
		t: number;
		avgO: number;
		avgT: number;
	};
	eff?: SchoolEfficiency;
	// (Head-to-head is in the headToHeads store, as the pros':
	// collegeHeadToHead.ts.)
};

// A school's final efficiency ratings for a season: adjusted offense and
// defense (points per 100 possessions), adjusted tempo (possessions per 40
// minutes), luck, and its schedule's strength (opponents' average margin,
// offense, defense, and the non-conference opponents' margin).
export type SchoolEfficiency = {
	o: number;
	d: number;
	t: number;
	luck: number;
	sos: number;
	oppO: number;
	oppD: number;
	ncsos: number;
};

// A school's row as saved before 12-05 (league database version 94), in a
// store of its own (schoolSeasons, keyed by `${season}-${sid}`). Turned into
// pro rows by common/collegeSeasonRows.ts (database upgrade, league files,
// an old build's sync changes).
export type LegacySchoolSeason = {
	rid: string;
	sid: number;
	season: number;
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
	prestige: number;
	seed?: number;
	tourneyRoundsWon: number;
	tourneyRegion?: number;
	tourneyOpening?: "won" | "lost";
	secondSeed?: number;
	secondRoundsWon?: number;
	confTourneyWon?: true;
	eventWon?: string;
	confTourneyRoundsWon: number;
	confSeed?: number;
	rank?: number;
	nilBudget?: number;
	nilPayroll?: number;
	revenues?: SchoolRevenues;
	expenses?: SchoolExpenses;
	expenseLevels?: Record<SchoolBudgetKey, number> & { games: number };
	cash?: number;
	att?: number;
	gpHome?: number;
	stats?: number[];
	oppStats?: number[];
	overtimes?: number;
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
		// Ranked 1 to 25, best first (more than 25 when schools tie for 25th).
		sids: number[];
		// Each one's rank, shared by schools tied on points (1 to 25 down sids
		// if unset, an older save's).
		ranks?: number[];
		// Each one's points (25 for a first-place vote down to 1 for 25th) and
		// first-place votes.
		points?: number[];
		firstPlace?: number[];
		// Each one's record when the poll came out.
		won?: number[];
		lost?: number[];
		// The rest of the schools with a vote, [sid, points], most first.
		others?: [number, number][];
		// Ballots cast.
		voters?: number;
		// After the national tournament (the regular season, without one).
		final?: true;
	}[];
};

// One of the poll's voters: a made-up writer or broadcaster from a college
// town, with the leanings real voters show (collegeLevel/polls.ts).
export type PollVoter = {
	vid: number;
	name: string;
	medium: "Newspaper" | "Website" | "Radio" | "TV" | "Podcast";
	town: string;
	state: string;
	// First season on the panel.
	since: number;
	// In standard deviations of the poll's own scores: how far his read of a
	// team wanders from everyone's, how much a program's name sways him, the
	// big conferences, teams from his state (half for his part of the
	// country), how much last week's ballot holds, and how hard this week's
	// results hit.
	noise: number;
	brand: number;
	power: number;
	home: number;
	stick: number;
	recency: number;
};

// Every ballot of the season's polls, week by week as SchoolPolls.weeks:
// each voter who voted (vids) and his 25 schools, first to 25th.
export type SchoolPollBallots = {
	season: number;
	weeks: {
		vids: number[];
		ballots: number[][];
	}[];
};

// THE PROJECTED BRACKET (collegeLevel/bracketology.ts): the field as a
// bracketologist sees it, on the real cadence (weekly, then twice a week in
// February, daily in March), every edition of the season kept.
export type BracketologyEdition = {
	// The college day it's out (the morning: results through `through`).
	day: number;
	through: number;
	// The last one, the morning of Selection Sunday.
	final?: true;
	// Down the S-curve: [sid, region, seed line] (an opening round pair
	// shares its region and seed).
	field: [number, number, number][];
	// The projected automatic bids.
	autos: number[];
	// The at-large teams in the opening round.
	openingAtLarge: number[];
	// The next best at-large teams left out, in order.
	out: number[];
};
export type CollegeBracketology = {
	season: number;
	editions: BracketologyEdition[];
};

// A school's rank in a poll week: shared by ties (1 to 25 down the list in an
// older save's week).
export const pollWeekRanks = (week: SchoolPolls["weeks"][number]) =>
	new Map(week.sids.map((sid, i) => [sid, week.ranks?.[i] ?? i + 1]));

// THE TOP 25 RANK BESIDE A SCHOOL'S NAME ("5 Durham"), as college TV and
// sites show it: each ranked school's rank (by sid) in the season's latest
// poll, or with `day`, in the poll out before that college day - the rank a
// school took into a game played that day. Only the season being played
// keeps its polls (a past season's games carry theirs, GameTeam rank).
export const pollRanks = (
	polls: SchoolPolls | undefined,
	season: number,
	day?: number,
) => {
	const ranks = new Map<number, number>();
	if (polls?.season !== season) {
		return ranks;
	}
	let week = day === undefined ? polls.weeks.at(-1) : undefined;
	if (day !== undefined) {
		for (const w of polls.weeks) {
			if (w.day < day) {
				week = w;
			}
		}
	}
	if (week) {
		for (const [sid, rank] of pollWeekRanks(week)) {
			if (rank <= 25) {
				ranks.set(sid, rank);
			}
		}
	}
	return ranks;
};

// A SCHOOL'S RECORD as college shows it: overall, then its conference record
// once its conference games have started ("18-4, 9-2 Conf"; "7-1" before).
// (schoolConfRecord: the conference part alone, "9-2 Conf", where a page
// shows it on its own line.)
export const schoolConfRecord = (t: {
	wonConf?: number;
	lostConf?: number;
}) => {
	const wl = schoolConfWL(t);
	return wl !== undefined ? `${wl} Conf` : undefined;
};
// (schoolConfWL: the bare "9-2", where the conference record sits in
// parentheses after the overall one: "18-4 (9-2)".)
export const schoolConfWL = (t: { wonConf?: number; lostConf?: number }) => {
	const wonConf = t.wonConf ?? 0;
	const lostConf = t.lostConf ?? 0;
	return wonConf + lostConf > 0 ? `${wonConf}-${lostConf}` : undefined;
};
export const schoolRecord = (t: {
	won: number;
	lost: number;
	wonConf?: number;
	lostConf?: number;
}) => {
	const conf = schoolConfRecord(t);
	return conf !== undefined
		? `${t.won}-${t.lost}, ${conf}`
		: `${t.won}-${t.lost}`;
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
	// Rounds played at the better seed's home (the second tournament's until
	// the semifinals, from 2027 the final; some conference tournaments'
	// early rounds).
	campusRounds?: number;
	// Schools that host their first game whatever their seed (the second
	// tournament's exempt bids, from 2027).
	hosts?: number[];
};

export type CollegePostseason = {
	season: number;
	brackets: CollegeBracket[];
	// The next game id for a game made once the teams are known.
	nextGid: number;
};

// Two schools that play every season (collegeLevel/rivalries.ts): in one
// conference twice, the second in the last round of league play; else on
// their usual weekend.
export type CollegeRivalryWhen = "nov" | "dec" | "holiday";
export type CollegeRivalry = {
	sids: [number, number];
	name?: string;
	when?: CollegeRivalryWhen;
	neutral?: boolean;
};

// A college game to be played: a row of the pro schedule store (since
// 12-05, league database version 95), with a college gid (common/college.ts)
// and school tids. day is the college day of the season, 1-based; several
// can fall on one pro day.
export type CollegeScheduleGame = ScheduleGame & {
	kind: CollegeGameKind;
	neutralSite?: boolean;
};

// What a college game's row keeps beyond a pro one's, as the schedule maker
// hands it to setSchedule (season/setSchedule.ts).
export type CollegeScheduleRow = Pick<
	CollegeScheduleGame,
	"kind" | "neutralSite"
>;

// One as saved before, in a store of its own (collegeSchedule, by sids).
// Turned into a schedule row by common/collegeBox.ts
// collegeScheduleOfLegacy (database upgrade, league files, an old build's
// sync changes).
export type LegacyCollegeScheduleGame = {
	gid: number;
	day: number;
	homeSid: number;
	awaySid: number;
	kind: CollegeGameKind;
	neutralSite?: boolean;
};

// The box score stats a college line (CollegeLine) shows; old saves kept
// player lines as rows of these numbers in this order
// (LegacyCollegeStatsRow).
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

// A COLLEGE GAME IS SAVED AS A PRO GAME (the pro writer's box score,
// writeGameStats.ts gameSimToBoxScore), so the pro box score, recap, game
// log and their arrows run on it unchanged. Schools are the teams, by their
// tids (schoolTid), and college gids are season * 100000 + n (>= 1e7). Saved
// in the games store with the pro games (Alex 12-05: saved exactly the way
// BBGM saves). Pro code that reads a whole season's games (standings, the
// ticker, sync checks, the live game) reads the pro ones only, by gid
// (db/merged/games.ts, the cache's games); college pages read theirs with the
// college selectors. Slim box scores (League Settings) keep no players and no
// lineup data.
export type CollegeGame = Game & {
	kind: CollegeGameKind;
	day: number;
	// In a shared league, played as its own slice of the sim-day fence (a
	// league mate's game, or a night watched before the pro day): the pro
	// day the slice was claimed on, so a result that waited in the outbox is
	// asked of the fence again before it goes up (sync/simDayFence.ts
	// fencedGamesIn). A college game's own day is on its own calendar.
	fenceDay?: number;
	// The place on the scouts' board (Draft Scouting's order, college
	// players) of the best prospect of either school, the week it was
	// played - kept when Save Old Box Scores or Auto-Save Replays keep top
	// prospects' games (collegeLevel/prospects.ts).
	prospectRank?: number;
};

// A college stat line IS A PRO STATS ROW on the player (p.stats, tid = his
// school's), written with the pro writer's math (collegeLevel/stats.ts).
// The college-only pages read a season's line in this shape: regular season
// and postseason added up, box score stats only (collegeLevel/stats.ts
// collegeLinesOf).
export type CollegeLine = Record<CollegeBoxStat, number> & {
	pid: number;
	season: number;
	sid: number;
	tid: number;
	gp: number;
	// PER by the pro math (BBGM's advStats), regular season and
	// postseason weighted by minutes; none on lines saved before it was
	// kept.
	per?: number;
};

// College stat lines from before 12-05 (league database version 92): one
// compact row of COLLEGE_BOX_STATS a season, postseason included.
export type LegacyCollegeStatsRow = {
	rid: string;
	pid: number;
	season: number;
	sid: number;
	gp: number;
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
	// A college career already written, played by College History
	// (collegeLevel/history.ts): it ends where his real one did (a pro
	// drafted before the schools arrived, on his draft-day ratings; one at
	// school when they arrived, as he was then), so he's back every season
	// (never in the portal, never let go) and his ratings follow the path
	// there exactly (realProgs.ts). Only while a season of it is played.
	written?: true;
	// The season such a career ends with the draft (his draft year), as a
	// real player's kept class does (realDraft.ts realDraftYear).
	until?: number;
};

// COLLEGE HISTORY (collegeLevel/history.ts): the seasons before the schools
// arrived, played one at a time by the college engine, from `from` through
// `to` (the season before they arrived); `next` is the next one to play.
// Each school's prestige carries from one to the next, as it would have.
export type CollegeHistoryPlan = {
	from: number;
	to: number;
	next: number;
	schools: Record<
		number,
		{ prestige: number; prestigeHistory?: number; adGrades?: AdGrade[] }
	>;
	// Its own game state as its last season left it (the portal, recruiting,
	// the poll panel...), where its next season picks up.
	state?: Record<string, unknown>;
};

// A career College History writes: his school, his first and last seasons
// there, the season his ratings are known at (target), for one drafted in
// it his draft year (until), and his NIL deal for the next season.
export type CollegeHistoryCareer = {
	pid: number;
	sid: number;
	year0: number;
	last: number;
	target: number;
	until?: number;
	nil?: number;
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

// A school after him. A computer school puts `rate` of its work into him a week
// (recruiting.ts workBoards); a coached one its coach's effort.
export type RecruitSuitor = {
	sid: number;
	// How well the school fits what he wants, before anyone recruits him.
	fit: number;
	rate: number;
	// Had him on an official visit.
	visit?: true;
	// Interest in its coach, who had him or recruited him at his last school
	// (coachMove.ts).
	knows?: number;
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
	// The offer he had there when he picked another school (its NIL is the
	// coach's again: recruiting.ts moveOn).
	lost?: number;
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
	transfer?: RecruitTransfer;
	// Coached schools' work, by sid.
	coached?: Record<number, RecruitCoached>;
	committed?: number;
	// What happened along the way, oldest first (kept on his
	// p.recruitments row once it's over).
	moves?: RecruitMove[];
};

export type RecruitTransfer = {
	fromSid: number;
	// His school let him go to make room for a better transfer
	// (cpuRecruiting.ts).
	released?: true;
	// Why he left (stay.ts): his reasons, or that his school didn't pay him.
	why?: string[];
};

// A move in his recruitment: a coached school's NIL offer (nil) or its
// pulling it, an official visit taken, a commitment, or a commitment ended
// (he flipped, or the school dropped him). week is the recruiting week (the
// portal's weeks run through its rounds, WEEKS_PER_ROUND each).
export type RecruitMove = {
	week: number;
	type: "offer" | "pull" | "visit" | "commit" | "decommit" | "drop";
	sid: number;
	nil?: number;
};

// RECRUITMENTS (p.recruitments): each time he was recruited, kept for good
// once it's over, oldest first, as p.injuries and p.salaries keep theirs:
// out of high school, and each trip through the transfer portal. (A
// recruitment going on now is p.recruit.)
export type PlayerRecruitment = {
	// The season he was recruited in (he plays the next one where he signed).
	season: number;
	// Out of the transfer portal: the school he left, and why.
	transfer?: RecruitTransfer;
	// Class (or portal) rank and stars, as the recruiting services saw him,
	// and the NIL a year he asked for (thousands). (Rank and ask: none on a
	// row from before 2026-12-08, made from his p.school.)
	rank?: number;
	stars?: number;
	ask?: number;
	// The schools after him at the end, the one he liked best first: what
	// each offered (NIL a year, thousands; none from a coached school that
	// never did), and whether he took an official visit there.
	schools: { sid: number; offer?: number; visit?: true }[];
	moves: RecruitMove[];
	// The school he signed with, and his NIL a year there. None: nobody
	// signed him (he went back to the draft, or left college basketball).
	sid?: number;
	nil?: number;
	// Signed once the transfer portal had closed, not on signing day.
	late?: true;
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
	// Declared for the draft (collegeLevel/declare.ts): he stays in at the
	// withdrawal deadline if draft.roll is under his chance there (pick and
	// log-odds on the board of those still in, before any NIL offer), unless
	// he's talked out of it.
	declared?: true;
	draft?: {
		pick: number;
		logit: number;
		why: { text: string; amount: number }[];
		roll: number;
		// Going pro (hiring an agent), or testing the waters (keeping his
		// eligibility). Undefined: going pro (saved before 12-07).
		plan?: "in" | "testing";
		// Teams' word at the draft combine: pick and log-odds above are
		// theirs from then on; his projected pick before it.
		combine?: { before: number };
	};
	// What his school did: paid him (NIL), or let him go. A declared
	// player's offer waits for his answer at the withdrawal deadline.
	offer?: number;
	walk?: true;
	// His answer to the offer.
	answer?: "yes" | "no";
	// His re-signing was logged when he said yes (stay.ts pay).
	reSigned?: true;
};

export type SchoolRecruiting = {
	season: number;
	targets: { pid: number; priority: RecruitPriority }[];
	// Recruits like a computer school.
	auto?: boolean;
	// Recent weeks' news, newest first.
	digest: { week: number; lines: string[] }[];
};
