import { runsOf, type RecapRuns } from "./recapRuns.ts";
import {
	careerOnFile,
	draftSlotOf,
	formerTeamOf,
	newTeamOf,
	playerPast,
	standingsNewsOf,
	stretchOf,
	type DraftSlot,
	type PlayerPast,
	type RaceRow,
	type StandingsNews,
	type Stretch,
	type TeamMove,
} from "./recapCareer.ts";
import getNumPlayoffTeams from "../core/season/getNumPlayoffTeams.ts";
import { getPlayoffsByConf } from "../core/season/getPlayoffsByConf.ts";
import { getFormattedAll } from "../core/team/getFormatted.ts";
import { getMaxPlayoffSeed } from "./standingsTable.ts";
import { buildLiveShown } from "./liveGameShown.ts";
import {
	ORDER_TEAMS_SEASON_ATTRS,
	ORDER_TEAMS_STATS,
	orderTeams,
} from "./orderTeams.ts";
import type { GameFlow } from "../../common/gameFlow.ts";
import type { Game, GamesOut } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import {
	atLevel,
	isCollegeGid,
	isSchoolTid,
	schoolTid as schoolTidOf,
	sidOfTid,
} from "../../common/college.ts";
import { schoolLocation } from "../../common/collegeTowns.ts";
import { townDateline } from "./townDateline.ts";
import { getSchoolGames } from "../core/collegeLevel/read.ts";
import { withCollegeDayTags } from "./recapCollegeText.ts";
import {
	classYearOf,
	makeCollegeRecapContext,
	transferredFrom,
	type RecapClassYear,
	type RecapCollegeGame,
	type RecapCollegeTeam,
} from "./recapCollege.ts";
import {
	addTotals,
	boxTotals,
	careerMilestone,
	homeAwayRecords,
	nextGameFor,
	pastSeasonTotals,
	playerEntering,
	playerVsOpponent,
	returnFromAbsence,
	seasonMilestone,
	scoringNorm,
	seasonSeries,
	seriesSoFar,
	standingOf,
	teamSeasonHighs,
	type ContextScheduleRow,
	type CountingTotals,
	type Milestone,
	type PlayerEntering,
	type ScoringNorm,
	type SeasonSeries,
	type SeriesGame,
	type TeamSeasonHighs,
	type VsOpponent,
} from "./recapContext.ts";
import { g } from "./index.ts";
import { getGameSpread, roundHalf } from "../../common/getGameSpread.ts";
import { getTeamInfoBySeason } from "./getTeamInfoBySeason.ts";
import {
	beginRecapBatch,
	endRecapBatch,
	getAutoDayRecap,
	getAutoRecap,
} from "./getAutoRecap.ts";
import {
	RECAP_MAX_GAMES,
	RECAP_MAX_DAYS,
	PHASE,
} from "../../common/constants.ts";

// Per-game averages we compute for a player (this season, career, playoffs).
export type RecapAverages = {
	gp: number;
	min: number;
	pts: number;
	reb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fgp: number; // FG%
	tpp: number; // 3P%
	ftp: number; // FT%
};

export type RecapCareerSeason = RecapAverages & {
	season: number;
	age?: number;
	teams?: string[]; // team abbrev(s) that season (more than one if traded)
};

// Career entry before team abbrevs are resolved (worker-internal).
type CareerRaw = RecapAverages & {
	season: number;
	age?: number;
	tids: number[];
};

// One player's box-score line, trimmed to the stats worth narrating, plus the
// broader context a real writer would have: season/playoff averages and, for key
// players, a season-by-season career line.
export type RecapPlayer = {
	name: string;
	pid: number;
	min: number;
	pts: number;
	reb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	pf: number;
	pm?: number;
	// Offensive rebounds (older box scores lack them).
	orb?: number;
	// Started the game, when the box score says so (older games do not).
	starter?: boolean;
	// What he brought into the game this season: games, highs, totals and
	// the streak he was on. See recapContext.ts.
	entering?: PlayerEntering;
	// A round number he passed in this game.
	milestone?: Milestone;
	// His first game back after sitting out three or more with an injury.
	returnFrom?: { games: number; type: string };
	// What he had done against tonight's opponent before tonight.
	vsOpponent?: VsOpponent;
	// Averages ENTERING this game - the game itself (and anything after) is
	// excluded, so "he came in averaging X" is always true of these numbers.
	seasonAvg?: RecapAverages;
	playoffAvg?: RecapAverages;
	// Past seasons only (the current season is the seasonAvg above).
	career?: RecapCareerSeason[];
	// Known for the men the loader looks up in full (the top handful by
	// scoring): his age this season, and whether it is his first.
	age?: number;
	rookie?: boolean;
	// A college player's class this season, and the school he transferred
	// from in his first season after it (see recapCollege.ts).
	classYear?: RecapClassYear;
	transferFrom?: { region: string; name: string };
	// Also for them: his career before tonight (regular season, when the
	// league holds all of it), where he was drafted (first two seasons), his
	// first game for this club after another, and his first against the club
	// he left. See recapCareer.ts.
	past?: PlayerPast;
	draft?: DraftSlot;
	newTeam?: RecapMove;
	formerTeam?: RecapMove;
	// Set when a player who PLAYED was hurt this game or played through an injury.
	injury?: {
		type: string;
		gamesRemaining: number;
		newThisGame?: boolean;
		playingThrough?: boolean;
		// On the NBA calendar: its days and the games they take in.
		daysRemaining?: number;
		gamesOut?: GamesOut;
	};
};

// A box score injury's NBA calendar days and games, when it has them.
const calendarInjury = (injury: {
	daysRemaining?: unknown;
	gamesOut?: GamesOut;
}) => ({
	...(typeof injury.daysRemaining === "number"
		? { daysRemaining: injury.daysRemaining }
		: {}),
	...(injury.gamesOut ? { gamesOut: { ...injury.gamesOut } } : {}),
});

export type RecapMove = TeamMove & { region: string; name: string };

// A player who did NOT play because of injury (the game's inactives).
export type RecapInjuryOut = {
	name: string;
	type: string;
	gamesRemaining: number;
	// What he had been playing this season entering the game, so the recap can
	// tell a rotation player's absence from the 14th man's - and how many
	// straight games he had already missed, so a long absence is not
	// re-reported every night.
	mpg?: number;
	missed?: number;
};

export type RecapLast10Game = {
	opp: string; // opponent abbrev
	home: boolean;
	won: boolean;
	pts: number;
	oppPts: number;
};

// Which past seasons ended in a championship, for the Finals payload. A title
// is a season whose playoffRoundsWon matches that season's own bracket depth.
const titleHistoryMemo = new Map<
	string,
	{ titles: number[]; seasons: number; season: number }
>();
const titleHistoryFor = async (
	tid: number,
	season: number,
): Promise<{ titles: number[]; seasons: number; season: number }> => {
	const key = `${season}|${tid}`;
	const hit = titleHistoryMemo.get(key);
	if (hit) {
		return hit;
	}
	const rows = await idb.merged.teamSeasons.getAll({ tid });
	const titles: number[] = [];
	let seasons = 0;
	for (const ts of rows) {
		if (ts.season >= season) {
			continue;
		}
		seasons += 1;
		const numPlayoffRounds = g.get("numGamesPlayoffSeries", ts.season).length;
		if (ts.playoffRoundsWon === numPlayoffRounds) {
			titles.push(ts.season);
		}
	}
	titles.sort((a, b) => a - b);
	const out = { titles, seasons, season };
	if (titleHistoryMemo.size > 400) {
		titleHistoryMemo.clear();
	}
	titleHistoryMemo.set(key, out);
	return out;
};

export type RecapTeam = {
	tid: number;
	region: string;
	name: string;
	abbrev: string;
	pts: number;
	players: RecapPlayer[];
	// Season record and quarter-by-quarter scoring for THIS game.
	record?: { won: number; lost: number };
	ptsQtrs?: number[];
	last10?: RecapLast10Game[];
	// Win/loss streak AS OF this game (includes this game's result).
	streak?: { won: boolean; count: number };
	// The streak the team carried INTO this game. When it points the other way
	// from `streak`, tonight ended it - and a long skid ending is a bigger
	// story than the win that ended it.
	streakBefore?: { won: boolean; count: number };
	// Players held out of this game due to injury.
	injuries?: RecapInjuryOut[];
	// Championship seasons BEFORE this one, with how many seasons of history
	// stand behind them and which season this is - loaded only for a Finals
	// game, so a clinch can say "first title in franchise history" without
	// claiming it over a two-season league.
	titleHistory?: { titles: number[]; seasons: number; season: number };
	seed?: number;
	// A school's dateline, from its home town ("DURHAM, N.C."): its region
	// is the school's name, no place (recapWire.ts townDateline).
	dateline?: string;
	// Regular-season home and road records through this game.
	homeRecord?: { won: number; lost: number };
	awayRecord?: { won: number; lost: number };
	// The season series against tonight's opponent, entering the game.
	seasonSeries?: SeasonSeries;
	// The next game on the schedule after this one.
	nextGame?: {
		day: number;
		// Its night, on an NBA-calendar schedule.
		date?: string;
		daysAway: number;
		home: boolean;
		// At a neutral site (a college event or tournament).
		neutral?: true;
		oppTid: number;
		oppName: string;
		oppAbbrev: string;
		oppRegion?: string;
	};
	// Conference standing after this game, and where it stood the day before.
	standing?: {
		conf: string;
		rank: number;
		gb: number;
		teams: number;
		won: number;
		lost: number;
		rankBefore?: number;
		gbBefore?: number;
		// First place: the gap to second. Otherwise: the leader's nickname.
		lead?: number;
		leader?: string;
	};
	// Whether this game set the team's (or the league's) season high.
	seasonHighs?: TeamSeasonHighs;
	// What the team had been scoring and allowing entering this game.
	norm?: ScoringNorm;
	// The earlier games of this playoff series, from this team's side.
	seriesSoFar?: SeriesGame[];
	// The run of road (or home) games this one is part of.
	stretch?: Stretch;
	// What the night settled in the race: a clinch, an elimination, the
	// first team to a win total.
	race?: StandingsNews;
	// A school's: its rank, conference record and standing, seed (see
	// recapCollege.ts).
	college?: RecapCollegeTeam;
};

// A playoff series' state for context (bracket entry the game belongs to).
export type RecapSeries = {
	round: number; // 1-indexed
	numRounds: number;
	bestOf?: number;
	homeAbbrev: string;
	awayAbbrev: string;
	homeSeed?: number;
	awaySeed?: number;
	// Series wins each team had ENTERING this game (before it was played), so the
	// recap can set the stakes and then narrate this game's result changing them.
	homeWon: number;
	awayWon: number;
};

// A play-in tournament game's context. These are single elimination, NOT a
// series, and carry different stakes than a normal playoff game:
//   - "seed7v8": winner claims the higher (prizeSeed) playoff seed, loser lives
//     on in the final play-in game
//   - "seed9v10": winner advances to the final play-in game, loser is eliminated
//   - "final": winner claims the last playoff seed (prizeSeed), loser eliminated
export type RecapPlayIn = {
	kind: "seed7v8" | "seed9v10" | "final";
	homeAbbrev: string;
	awayAbbrev: string;
	homeSeed?: number;
	awaySeed?: number;
	// The playoff seed the winner clinches (undefined for the 9v10 game, whose
	// winner only advances to the final).
	prizeSeed?: number;
};

// Everything an AI needs to write a recap of one completed game.
// Where a school plays, as a wire dateline. Undefined for a pro team.
const schoolDateline = async (tid: number) => {
	if (!isSchoolTid(tid)) {
		return undefined;
	}
	const s = await idb.cache.schools.get(sidOfTid(tid));
	const town = s ? schoolLocation(s) : undefined;
	return town && s ? townDateline(town.city, s.state) : undefined;
};

export type RecapGame = {
	gid: number;
	day: number;
	overtimes: number;
	winnerTid: number;
	playoffs: boolean;
	teams: [RecapTeam, RecapTeam];
	series?: RecapSeries;
	// Set instead of `series` when this is a play-in tournament game.
	playIn?: RecapPlayIn;
	// The pregame betting line: which team was favored and by how many points
	// (points 0 = pick'em). Undefined when it can't be computed (legacy games with
	// no stored OVRs). Lets the recap frame upsets/blowouts against expectations.
	spread?: { favTid: number; points: number };
	// A game level after the last overtime a league allows, settled in a
	// shootout: the shootout points, winner first. The teams' `pts` are then
	// equal, and the recap says how it was decided.
	shootout?: { won: number; lost: number };
	// Narrative highlights ZenGM already generated (game-winners, milestones, ...).
	clutchPlays: string[];
	// How the game unfolded, when the sim recorded it. See common/gameFlow.ts.
	flow?: GameFlow;
	// Its runs and dry spells, read from the stored score log. See
	// recapRuns.ts. Absent for games that kept no log.
	runs?: RecapRuns;
	// The night it was played ("YYYY-MM-DD"), on an NBA-calendar schedule.
	date?: string;
	// Played at a neutral site: no home city to put it in - but the site's
	// city, where it has one (a college tournament's, collegeLevel/sites.ts).
	neutral?: true;
	siteDateline?: string;
	// A college game's: its kind, and the tournament or event it is in (see
	// recapCollege.ts). The engine reads a college game as a regular-season
	// one (its postseason counts in its record and its season), and says the
	// rest from this.
	college?: RecapCollegeGame;
	// The regular season's length in games, so an injury that outlasts it is
	// "the rest of the season" and not "about 175 games".
	seasonGames?: number;
	// A women's league: the recap's pronouns are hers, and "six men in double
	// figures" is six players.
	gender?: "female";
	// Set ONLY for the All-Star Game. The game itself is still the normal box
	// score in `teams`; this carries the weekend extras (MVP + the dunk and
	// three-point contests) so the recap can cover the whole All-Star Weekend.
	allStar?: {
		mvp?: string;
		dunk?: { winner?: string; players: string[] };
		three?: { winner?: string; players: string[] };
		// The two squads' real names ("Team LeBron", "Eastern Conference"). The
		// game record's own team rows are the sentinel All-Star tids, which
		// getTeamInfoBySeason answers with region "All-Stars" and name "1"/"2" -
		// so a recap built from those read "1 beat 2 in the All-Star Game".
		teamNames?: [string, string];
	};
};

const STAT_KEYS = [
	"min",
	"fg",
	"fga",
	"tp",
	"tpa",
	"ft",
	"fta",
	"orb",
	"drb",
	"ast",
	"stl",
	"blk",
	"tov",
	"pf",
	"pts",
] as const;

const r1 = (x: number): number => Math.round(x * 10) / 10;
const pct = (made: number, att: number): number =>
	att > 0 ? Math.round((made / att) * 1000) / 10 : 0;

// The minimal shape of a completed game these record helpers read.
type RecapGameRow = {
	gid: number;
	day?: number;
	playoffs?: boolean;
	teams: { tid: number }[];
	won?: { tid: number; pts?: number; sPts?: number };
	lost?: { tid: number; pts?: number; sPts?: number };
};

// The series wins each team had ENTERING a given game (before it was played).
// Counts completed playoff games between the two teams with a SMALLER gid; the
// current game and any later ones are excluded. This reconstructs the pre-game
// series score from the games themselves, because the live playoffSeries.won
// totals reflect the state AFTER every game already played (including this one).
// Prefers the series' own gids list when present; otherwise falls back to
// head-to-head playoff games (two teams meet in exactly one series per
// postseason, so this is unambiguous).
export const seriesWinsBefore = (
	currentGid: number,
	homeTid: number,
	awayTid: number,
	gids: number[] | undefined,
	games: RecapGameRow[],
): { homeWon: number; awayWon: number } => {
	const winnerByGid = new Map<number, number>();
	for (const g of games) {
		if (g.won && g.lost) {
			winnerByGid.set(g.gid, g.won.tid);
		}
	}

	let homeWon = 0;
	let awayWon = 0;
	const tally = (gid: number) => {
		if (gid >= currentGid) {
			return; // only games strictly before this one
		}
		const winner = winnerByGid.get(gid);
		if (winner === homeTid) {
			homeWon += 1;
		} else if (winner === awayTid) {
			awayWon += 1;
		}
	};

	if (Array.isArray(gids) && gids.length > 0) {
		for (const gid of gids) {
			tally(gid);
		}
	} else {
		for (const g of games) {
			if (!g.playoffs || !g.won) {
				continue;
			}
			const t0 = g.teams[0]?.tid;
			const t1 = g.teams[1]?.tid;
			const samePair =
				(t0 === homeTid && t1 === awayTid) ||
				(t0 === awayTid && t1 === homeTid);
			if (samePair) {
				tally(g.gid);
			}
		}
	}

	return { homeWon, awayWon };
};

// A team's regular-season record AS OF a given day (through and including that
// day's games), reconstructed from the games rather than the live teamSeasons
// row - which holds the CURRENT record and would be wrong when recapping a past
// day. During the playoffs (upToDay past every regular-season day) this is the
// full regular-season record. Playoff games are excluded so this stays the
// regular-season record.
export const regularSeasonRecordAsOf = (
	tid: number,
	upToDay: number,
	games: RecapGameRow[],
): { won: number; lost: number } => {
	let won = 0;
	let lost = 0;
	for (const g of games) {
		if (g.playoffs || !g.won || !g.lost) {
			continue;
		}
		if ((g.day ?? 0) > upToDay) {
			continue;
		}
		if (g.teams[0]?.tid !== tid && g.teams[1]?.tid !== tid) {
			continue;
		}
		// A tie (equal points, no shootout) is neither. A league that allows
		// them keeps its own count; the recap's "(10-3)" is wins and losses.
		if (
			g.won.pts !== undefined &&
			g.won.pts === g.lost.pts &&
			g.won.sPts === undefined
		) {
			continue;
		}
		if (g.won.tid === tid) {
			won += 1;
		} else {
			lost += 1;
		}
	}
	return { won, lost };
};

// The streak a team is on through a day, regular season only: "Winning:
// Pelicans 6" in the night's Streaks.
export const regularSeasonStreakAsOf = (
	tid: number,
	upToDay: number,
	games: RecapGameRow[],
): { won: boolean; count: number } | undefined => {
	const mine = games
		.filter(
			(g) =>
				!g.playoffs &&
				!!g.won &&
				!!g.lost &&
				(g.day ?? 0) <= upToDay &&
				(g.teams[0]?.tid === tid || g.teams[1]?.tid === tid) &&
				!(
					g.won.pts !== undefined &&
					g.won.pts === g.lost.pts &&
					g.won.sPts === undefined
				),
		)
		.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid);
	if (mine.length === 0) {
		return undefined;
	}
	const won = mine[0]!.won!.tid === tid;
	let count = 0;
	for (const g of mine) {
		if ((g.won!.tid === tid) !== won) {
			break;
		}
		count += 1;
	}
	return { won, count };
};

// The next day of the schedule after `day`, regular season: the games
// already played on it and the ones still to come.
export const nextSlateAfter = (
	day: number,
	games: RecapGameRow[],
	schedule: readonly ContextScheduleRow[],
	// The next playoff day instead of the next regular-season one.
	playoffs = false,
): RecapNextSlate | undefined => {
	const later: { day: number; homeTid: number; awayTid: number }[] = [];
	for (const g of games) {
		const home = g.teams[0]?.tid;
		const away = g.teams[1]?.tid;
		if (
			!!g.playoffs === playoffs &&
			(g.day ?? 0) > day &&
			home !== undefined &&
			away !== undefined &&
			home >= 0 &&
			away >= 0
		) {
			later.push({ day: g.day ?? 0, homeTid: home, awayTid: away });
		}
	}
	for (const r of schedule) {
		if (r.day > day && r.homeTid >= 0 && r.awayTid >= 0) {
			later.push({ day: r.day, homeTid: r.homeTid, awayTid: r.awayTid });
		}
	}
	if (later.length === 0) {
		return undefined;
	}
	const next = Math.min(...later.map((x) => x.day));
	const seen = new Set<string>();
	const out: RecapNextSlate["games"] = [];
	for (const x of later) {
		const key = `${x.homeTid}-${x.awayTid}`;
		if (x.day === next && !seen.has(key)) {
			seen.add(key);
			out.push({ homeTid: x.homeTid, awayTid: x.awayTid });
		}
	}
	return { day: next, games: out };
};

// Who is seeded together, and how many spots each group has: the play-in
// takes in the last two spots and the two below.
export const raceRulesFor = async (
	season: number,
): Promise<{ byConf: boolean; direct: number; reach: number } | undefined> => {
	try {
		const byConf = await getPlayoffsByConf(season);
		const { numPlayoffTeams, numPlayInTeams } =
			await getNumPlayoffTeams(season);
		const groups = byConf || 1;
		const perGroup = numPlayoffTeams / groups;
		const playIn = numPlayInTeams / groups;
		if (!Number.isInteger(perGroup) || !Number.isInteger(playIn)) {
			return undefined;
		}
		return {
			byConf: !!byConf,
			direct: playIn > 0 ? perGroup - playIn : perGroup,
			reach: perGroup + playIn,
		};
	} catch {
		return undefined;
	}
};

type Totals = Record<(typeof STAT_KEYS)[number], number> & { gp: number };

const aggregate = (rows: any[]): Totals => {
	const tot: Totals = {
		gp: 0,
		min: 0,
		fg: 0,
		fga: 0,
		tp: 0,
		tpa: 0,
		ft: 0,
		fta: 0,
		orb: 0,
		drb: 0,
		ast: 0,
		stl: 0,
		blk: 0,
		tov: 0,
		pf: 0,
		pts: 0,
	};
	for (const row of rows) {
		tot.gp += row.gp ?? 0;
		for (const key of STAT_KEYS) {
			tot[key] += row[key] ?? 0;
		}
	}
	return tot;
};

const toAverages = (tot: Totals): RecapAverages => {
	const gp = tot.gp || 1;
	return {
		gp: tot.gp,
		min: r1(tot.min / gp),
		pts: r1(tot.pts / gp),
		reb: r1((tot.orb + tot.drb) / gp),
		ast: r1(tot.ast / gp),
		stl: r1(tot.stl / gp),
		blk: r1(tot.blk / gp),
		tov: r1(tot.tov / gp),
		fgp: pct(tot.fg, tot.fga),
		tpp: pct(tot.tp, tot.tpa),
		ftp: pct(tot.ft, tot.fta),
	};
};

// Career context for a player: PAST seasons only, season by season, with age
// and team[s]. The current season is deliberately excluded - its live totals
// include the game being recapped (and any games after it), and a "this
// season" number that already contains the game misreads as what the player
// came in averaging. The current season is covered by the entering-this-game
// averages instead. Only requested for key players, to keep the prompt from
// ballooning. Teams are returned as raw tids; the caller resolves to abbrevs.
const playerCareer = (player: any, season: number): CareerRaw[] | undefined => {
	const stats: any[] = Array.isArray(player?.stats) ? player.stats : [];
	const regular = stats.filter((s) => !s.playoffs && s.season !== season);

	const bornYear =
		typeof player?.born?.year === "number" ? player.born.year : undefined;
	const bySeason = new Map<number, any[]>();
	for (const row of regular) {
		const arr = bySeason.get(row.season) ?? [];
		arr.push(row);
		bySeason.set(row.season, arr);
	}
	const careerRaw = [...bySeason.entries()]
		.map(([s, rows]) => ({
			season: s,
			tot: aggregate(rows),
			tids: [
				...new Set(
					rows.map((r) => r.tid).filter((t) => typeof t === "number" && t >= 0),
				),
			] as number[],
		}))
		.filter(({ tot }) => tot.gp > 0)
		.sort((a, b) => a.season - b.season)
		.map(({ season: s, tot, tids }) => ({
			season: s,
			age: bornYear !== undefined ? s - bornYear : undefined,
			tids,
			...toAverages(tot),
		}));
	return careerRaw.length > 0 ? careerRaw : undefined;
};

// One player's box line in one completed game, tagged so averages can be
// computed AS OF a given game.
export type PlayerGameLine = {
	day: number;
	gid: number;
	playoffs: boolean;
	// The club he played for, and against.
	tid?: number;
	oppTid?: number;
	row: Record<string, number>;
};

// A player's averages ENTERING a given game (strictly earlier games only).
// Live season totals can't be used for this: they include the game being
// recapped (and, when recapping a past day, every game after it too), and a
// reader - human or AI - reads "season average" as the pregame number. E.g. a
// 16 ppg scorer who erupts for 46 lifts his post-game average to 26; feeding
// 26 produces "he came in averaging 26 and nearly doubled it".
export const enteringAverages = (
	lines: PlayerGameLine[],
	beforeGid: number,
	beforeDay: number,
	playoffs: boolean,
): RecapAverages | undefined => {
	const rows = lines
		.filter(
			(l) =>
				l.playoffs === playoffs &&
				(l.day < beforeDay || (l.day === beforeDay && l.gid < beforeGid)),
		)
		.map((l) => l.row);
	if (rows.length === 0) {
		return undefined;
	}
	const tot = aggregate(rows);
	return tot.gp > 0 ? toAverages(tot) : undefined;
};

// Season usage for a player held out of a game: regular-season minutes per
// game entering it (none if he has not played this season), and how many of
// his team's games in a row he has now sat out, counted from his last box
// line - so it keeps counting through the playoffs.
const injuredUsage = (
	linesByPid: Map<number, PlayerGameLine[]>,
	teamGames: { day: number; gid: number }[],
	pid: unknown,
	beforeGid: number,
	beforeDay: number,
): { mpg?: number; missed?: number } => {
	if (typeof pid !== "number") {
		return {};
	}
	const lines = linesByPid.get(pid) ?? [];
	const before = (day: number, gid: number) =>
		day < beforeDay || (day === beforeDay && gid < beforeGid);
	const avg = enteringAverages(lines, beforeGid, beforeDay, false);
	let last: { day: number; gid: number } | undefined;
	for (const l of lines) {
		if (
			before(l.day, l.gid) &&
			(!last || l.day > last.day || (l.day === last.day && l.gid > last.gid))
		) {
			last = { day: l.day, gid: l.gid };
		}
	}
	let missed = 0;
	for (const g of teamGames) {
		if (
			before(g.day, g.gid) &&
			(!last || g.day > last.day || (g.day === last.day && g.gid > last.gid))
		) {
			missed += 1;
		}
	}
	return { ...(avg ? { mpg: avg.min } : {}), missed };
};

// Each team's completed games this season, for counting the games a man has
// sat out in a row.
const gamesByTeam = (
	allGames: {
		gid: number;
		day?: number;
		won?: any;
		lost?: any;
		teams: { tid: number }[];
	}[],
): Map<number, { day: number; gid: number }[]> => {
	const out = new Map<number, { day: number; gid: number }[]>();
	for (const game of allGames) {
		if (!game.won || !game.lost) {
			continue;
		}
		for (const t of game.teams) {
			const arr = out.get(t.tid) ?? [];
			arr.push({ day: game.day ?? 0, gid: game.gid });
			out.set(t.tid, arr);
		}
	}
	return out;
};

// The game/day budgets for one recap run (RECAP_MAX_GAMES / RECAP_MAX_DAYS,
// the same on every device):
//
// - Games: each recap is several paragraphs of AI output, so an unbounded
//   sweep of a whole unrecapped season would blow past any model's reply
//   length; whatever doesn't fit stays note-less and the next Copy sweeps it up.
// - Days: one recap run also backfills WHOLE-DAY recaps for up to this many
//   days it covers (oldest first, FIFO) - so the day recap is never tied to the
//   day the user happens to be viewing; it fills in whichever days are missing one.

// A compact one-day results slate, for a day that needs a recap but whose games
// aren't in the detailed blocks (they were already game-recapped). Enough for the
// AI to write that day's overview: final scores, winner, and each team's leading
// scorer.
export type RecapDaySlate = {
	day: number;
	games: {
		away: string; // "Region Name"
		home: string;
		awayPts: number;
		homePts: number;
		winner: string; // "Region Name" of the winner
		topAway?: { name: string; pts: number };
		topHome?: { name: string; pts: number };
	}[];
};

// A MONONYM LEAVES A TRAILING SPACE. Stored game records build the name as
// `${firstName} ${lastName}`, and a player with no surname - Nene, Pele,
// Ronaldinho - comes out as "Nene " with the space still on it. Downstream that
// became "Nene 's 25 points and 11 rebounds", every time he had a good night.
//
// Fixed at the source too (core/game/writeGameStats.ts), but games already
// played carry the old string forever, so the recap layer cleans what it reads
// rather than trusting it.
export const cleanName = (name: unknown): string =>
	String(name ?? "Unknown")
		.replaceAll(/\s+/g, " ")
		.trim() || "Unknown";

// The league standings AS OF a given league day, split by conference, so a day
// recap can talk about the playoff picture accurately for that day (not the
// current, later state). One per day recap needed.
export type RecapDayStandings = {
	day: number;
	// How many teams from each conference make the playoffs, so a race
	// sentence can name the cut line rather than guess at it.
	playoffSpots?: number;
	// The places the Standings page draws a line under in a conference's
	// table (the last spot clear of the play-in, the last playoff seed).
	lines?: number[];
	// The season's length and the race's lines, for the night's "The race":
	// the spots that go straight to the playoffs and the ones that reach at
	// least the play-in, per conference when the playoffs are seeded by
	// conference.
	numGames?: number;
	race?: { byConf: boolean; direct: number; reach: number };
	// The one shown first (the college's: the Top 25, or a conference picked).
	selected?: number;
	confs: {
		name: string;
		// A college conference's (its standings page).
		cid?: number;
		// The college Top 25: poll ranks and overall records, no games back.
		top25?: true;
		teams: {
			rank: number;
			tid?: number;
			abbrev: string;
			region: string;
			name: string;
			won: number;
			lost: number;
			// Games back of the team ranked first, which goes negative for a team
			// below it with a better won-lost difference (18-5 ranked over 20-6).
			// The recap prose reads it that way; the standings table shows
			// helpers.gbFromBest instead.
			gb: number;
			// The streak it is on, and where it stood the day before.
			streak?: { won: boolean; count: number };
			rankBefore?: number;
		}[];
	}[];
};

// The next day of the schedule after a night: who plays whom.
export type RecapNextSlate = {
	day: number;
	games: { homeTid: number; awayTid: number }[];
	// The clubs by name, for a playoff slate that can hold a club that did
	// not play tonight (a series won early, waiting on the next round).
	names?: Record<number, { region: string; name: string }>;
};

// Which completed games one recap run covers: every completed game this season
// still missing a recap note - so days that were simmed past get their recaps
// generated in the same run instead of paging through them day by day. Games
// that already have a note are skipped, so a recap is never overwritten. Strict
// FIFO: chronological order, and when the cap bites, the OLDEST games keep
// their slots - a deep backlog is cleared oldest-first across successive runs,
// never leapfrogged by newer days.
//
// The sweep never crosses the regular-season/playoff boundary: a run stays
// within the phase of the day the user clicked Copy on. So clicking Copy on the
// first playoff day starts the playoffs fresh instead of dragging in a backlog
// of un-recapped regular-season games (and vice versa).
export const selectRecapGames = <
	T extends { gid: number; day?: number; playoffs?: unknown; note?: unknown },
>(
	completed: T[],
	day: number,
	maxGames: number,
): T[] => {
	// Phase of the clicked day: the games on that exact day settle it (a day is
	// entirely regular season or entirely playoffs). If none are on that day,
	// fall back to whether any playoff game has been played by then.
	const gamesOnDay = completed.filter((game) => (game.day ?? 0) === day);
	const isPlayoffs =
		gamesOnDay.length > 0
			? gamesOnDay.some((game) => !!game.playoffs)
			: completed.some((game) => !!game.playoffs && (game.day ?? 0) <= day);

	return completed
		.filter((game) => !game.note && !!game.playoffs === isPlayoffs)
		.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid)
		.slice(0, maxGames);
};

// Completed games for a recap run (see selectRecapGames), each with team
// names, every box-score line, season/career/playoff averages, records,
// quarter scoring, a last-10 game log, and (in the playoffs) the
// series/bracket state - the raw material a "Copy AI Prompt" button bakes
// into a recap prompt.
export const getDayGamesForRecap = async ({
	season,
	day,
}: {
	season: number;
	day: number;
}): Promise<{
	games: RecapGame[];
	dayRecapDays: number[];
	daySlates: RecapDaySlate[];
	standingsByDay: RecapDayStandings[];
}> => {
	const allGames = await idb.merged.games.getAll({ season });

	// The All-Star Game is a normal game record with sentinel team ids (-1 home,
	// -2 away). Its MVP and the weekend contests live on the separate allStars
	// object, which we fold into that game's recap below.
	const allStars = await idb.merged.allStars.get(season);
	const isAllStarGame = (game: { teams: { tid: number }[] }): boolean =>
		game.teams[0]?.tid === -1 && game.teams[1]?.tid === -2;

	const allStarPayload = (): RecapGame["allStar"] => {
		if (!allStars) {
			return {};
		}
		const contest = (
			c: { players: { name: string }[]; winner?: number } | undefined,
		): { winner?: string; players: string[] } | undefined => {
			if (!c) {
				return undefined;
			}
			return {
				winner:
					typeof c.winner === "number" ? c.players[c.winner]?.name : undefined,
				players: c.players.map((p) => p.name),
			};
		};
		return {
			mvp: allStars.mvp?.name,
			dunk: contest(allStars.dunk),
			three: contest(allStars.three),
			teamNames: allStars.teamNames,
		};
	};

	const games = selectRecapGames(
		allGames.filter((game) => game.won && game.lost),
		day,
		RECAP_MAX_GAMES,
	);

	// Every player's box line from every completed game this season, so each
	// recapped game can report what a player was averaging ENTERING it (see
	// enteringAverages). Not the All-Star Game's: it is no game of his
	// season, and his player page leaves it out of his stats and highs too.
	const linesByPid = new Map<number, PlayerGameLine[]>();
	for (const game of allGames) {
		if (!game.won || !game.lost || isAllStarGame(game)) {
			continue;
		}
		for (const t of game.teams) {
			for (const p of (t as any).players ?? []) {
				if ((p?.min ?? 0) > 0 && typeof p?.pid === "number") {
					const arr = linesByPid.get(p.pid) ?? [];
					arr.push({
						day: game.day ?? 0,
						gid: game.gid,
						playoffs: !!game.playoffs,
						row: { ...p, gp: 1 },
					});
					linesByPid.set(p.pid, arr);
				}
			}
		}
	}
	const teamGames = gamesByTeam(allGames);

	// Team info memo so we resolve each team's name/abbrev at most once.
	const teamInfoCache = new Map<
		number,
		{ region: string; name: string; abbrev: string } | undefined
	>();
	const teamInfo = async (tid: number) => {
		if (!teamInfoCache.has(tid)) {
			teamInfoCache.set(tid, await getTeamInfoBySeason(tid, season));
		}
		return teamInfoCache.get(tid);
	};
	const abbrevOf = async (tid: number) =>
		(await teamInfo(tid))?.abbrev ?? "???";

	// A team's abbrev in a SPECIFIC (historical) season, for career lines.
	const abbrevSeasonCache = new Map<string, string>();
	const abbrevBySeasonTid = async (tid: number, s: number): Promise<string> => {
		const key = `${tid}:${s}`;
		if (!abbrevSeasonCache.has(key)) {
			const info = await getTeamInfoBySeason(tid, s);
			abbrevSeasonCache.set(key, info?.abbrev ?? "???");
		}
		return abbrevSeasonCache.get(key)!;
	};

	// A team's last 10 completed games up to and including this day.
	const last10For = async (
		tid: number,
		upToDay: number,
	): Promise<RecapLast10Game[]> => {
		const teamGames = allGames
			.filter(
				(game) =>
					game.won &&
					game.lost &&
					(game.day ?? 0) <= upToDay &&
					(game.teams[0].tid === tid || game.teams[1].tid === tid),
			)
			.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid)
			.slice(0, 10);

		const out: RecapLast10Game[] = [];
		for (const game of teamGames) {
			const home = game.teams[0].tid === tid;
			const mine = home ? game.teams[0] : game.teams[1];
			const opp = home ? game.teams[1] : game.teams[0];
			out.push({
				opp: await abbrevOf(opp.tid),
				home,
				won: game.won.tid === tid,
				pts: mine.pts,
				oppPts: opp.pts,
			});
		}
		return out;
	};

	// A team's win/loss streak as of a given day (counts back from its most
	// recent completed game, which is the game being recapped).
	const streakFor = (
		tid: number,
		upToDay: number,
	): { won: boolean; count: number } | undefined => {
		const teamGames = allGames
			.filter(
				(game) =>
					game.won &&
					game.lost &&
					(game.day ?? 0) <= upToDay &&
					(game.teams[0].tid === tid || game.teams[1].tid === tid),
			)
			.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid);
		if (teamGames.length === 0) {
			return undefined;
		}
		const won = teamGames[0]!.won.tid === tid;
		let count = 0;
		for (const game of teamGames) {
			if ((game.won.tid === tid) === won) {
				count += 1;
			} else {
				break;
			}
		}
		return { won, count };
	};

	// Playoff series lookup for the current postseason. numGamesPlayoffSeries is
	// the best-of length PER ROUND (customizable, so not always 7); index it by
	// the 0-based round to tell the recap how long each series actually is.
	const playoffSeries = await idb.cache.playoffSeries.get(season);
	const numGamesPlayoffSeries = g.get("numGamesPlayoffSeries", season);
	const seriesForGame = async (game: any): Promise<RecapSeries | undefined> => {
		if (!playoffSeries || !Array.isArray(playoffSeries.series)) {
			return undefined;
		}
		const [tidA, tidB] = [game.teams[0].tid, game.teams[1].tid];
		for (let round = playoffSeries.series.length - 1; round >= 0; round--) {
			const matchups = playoffSeries.series[round];
			if (!matchups) {
				continue;
			}
			for (const matchup of matchups) {
				const home = matchup?.home;
				const away = matchup?.away;
				if (!home || !away) {
					continue;
				}
				const byGid = matchup.gids?.includes(game.gid);
				const byTid =
					(home.tid === tidA && away.tid === tidB) ||
					(home.tid === tidB && away.tid === tidA);
				if (byGid || byTid) {
					// Series record ENTERING this game, reconstructed from the games
					// themselves - not home.won/away.won, which are the current totals.
					const { homeWon, awayWon } = seriesWinsBefore(
						game.gid,
						home.tid,
						away.tid,
						matchup.gids,
						allGames,
					);
					return {
						round: round + 1,
						numRounds: playoffSeries.series.length,
						bestOf: numGamesPlayoffSeries?.[round],
						homeAbbrev: home.abbrev ?? (await abbrevOf(home.tid)),
						awayAbbrev: away.abbrev ?? (await abbrevOf(away.tid)),
						homeSeed: home.seed,
						awaySeed: away.seed,
						homeWon,
						awayWon,
					};
				}
			}
		}
		return undefined;
	};

	// Play-in tournament lookup. During the play-in, matchups live in
	// playoffSeries.playIns (not .series), so a play-in game is otherwise
	// indistinguishable from a normal playoff game - this classifies it.
	const playInForGame = async (game: any): Promise<RecapPlayIn | undefined> => {
		const playIns = playoffSeries?.playIns;
		if (!Array.isArray(playIns)) {
			return undefined;
		}
		const [tidA, tidB] = [game.teams[0].tid, game.teams[1].tid];
		for (const playIn of playIns) {
			for (let j = 0; j < playIn.length; j++) {
				const matchup: any = playIn[j];
				const home = matchup?.home;
				const away = matchup?.away;
				if (!home || !away) {
					continue;
				}
				const byGid = matchup.gids?.includes(game.gid);
				const byTid =
					(home.tid === tidA && away.tid === tidB) ||
					(home.tid === tidB && away.tid === tidA);
				if (byGid || byTid) {
					const kind = j === 0 ? "seed7v8" : j === 1 ? "seed9v10" : "final";
					let prizeSeed: number | undefined;
					if (kind === "seed7v8") {
						// Winner takes the better (numerically lower) of the two seeds.
						prizeSeed = Math.min(home.seed, away.seed);
					} else if (kind === "final") {
						// Winner takes the last playoff spot (the 8-seed slot from the
						// group's 7-vs-8 game).
						prizeSeed = playIn[0]?.away?.seed;
					}
					return {
						kind,
						homeAbbrev: home.abbrev ?? (await abbrevOf(home.tid)),
						awayAbbrev: away.abbrev ?? (await abbrevOf(away.tid)),
						homeSeed: home.seed,
						awaySeed: away.seed,
						prizeSeed,
					};
				}
			}
		}
		return undefined;
	};

	const seedOf = (tid: number): number | undefined => {
		if (!playoffSeries || !Array.isArray(playoffSeries.series)) {
			return undefined;
		}
		for (const matchups of playoffSeries.series) {
			for (const matchup of matchups ?? []) {
				if (matchup?.home?.tid === tid) {
					return matchup.home.seed;
				}
				if (matchup?.away?.tid === tid) {
					return matchup.away?.seed;
				}
			}
		}
		return undefined;
	};

	const result: RecapGame[] = [];
	for (const game of games) {
		const playoffs = !!game.playoffs;
		const allStar = isAllStarGame(game);

		const teams = [] as unknown as [RecapTeam, RecapTeam];
		for (const t of game.teams) {
			const info = await teamInfo(t.tid);

			const allPlayers = Array.isArray(t.players) ? t.players : [];

			// Players who missed the game due to injury (the inactives).
			const injuries: RecapInjuryOut[] = allPlayers
				.filter(
					(p: any) =>
						(p?.min ?? 0) === 0 && p?.injury && p.injury.gamesRemaining > 0,
				)
				.map((p: any) => ({
					name: cleanName(p?.name),
					type: String(p.injury.type ?? "injury"),
					gamesRemaining: p.injury.gamesRemaining ?? 0,
					...injuredUsage(
						linesByPid,
						teamGames.get(t.tid) ?? [],
						p?.pid,
						game.gid,
						game.day ?? day,
					),
				}));

			// Rank players by scoring so we only pull full career context for the
			// team's top handful (keeps the prompt rich but not enormous).
			const played = allPlayers.filter((p: any) => (p?.min ?? 0) > 0);
			const topByPts = new Set(
				[...played]
					.sort((a: any, b: any) => (b?.pts ?? 0) - (a?.pts ?? 0))
					.slice(0, 6)
					.map((p: any) => p.pid),
			);

			const players: RecapPlayer[] = [];
			for (const p of played) {
				const base: RecapPlayer = {
					name: cleanName(p?.name),
					pid: p?.pid,
					min: Math.round(p?.min ?? 0),
					pts: p?.pts ?? 0,
					reb: (p?.orb ?? 0) + (p?.drb ?? 0),
					ast: p?.ast ?? 0,
					stl: p?.stl ?? 0,
					blk: p?.blk ?? 0,
					tov: p?.tov ?? 0,
					fg: p?.fg ?? 0,
					fga: p?.fga ?? 0,
					tp: p?.tp ?? 0,
					tpa: p?.tpa ?? 0,
					ft: p?.ft ?? 0,
					fta: p?.fta ?? 0,
					pf: p?.pf ?? 0,
					pm: typeof p?.pm === "number" ? p.pm : undefined,
					injury:
						p?.injury && (p.injury.newThisGame || p.injury.playingThrough)
							? {
									type: String(p.injury.type ?? "injury"),
									gamesRemaining: p.injury.gamesRemaining ?? 0,
									newThisGame: !!p.injury.newThisGame,
									playingThrough: !!p.injury.playingThrough,
									...calendarInjury(p.injury),
								}
							: undefined,
				};

				if (typeof p?.pid === "number") {
					const lines = linesByPid.get(p.pid) ?? [];
					base.seasonAvg = enteringAverages(
						lines,
						game.gid,
						game.day ?? day,
						false,
					);
					if (playoffs) {
						base.playoffAvg = enteringAverages(
							lines,
							game.gid,
							game.day ?? day,
							true,
						);
					}
				}

				const full =
					typeof p?.pid === "number" && topByPts.has(p.pid)
						? await idb.cache.players.get(p.pid)
						: undefined;
				if (full) {
					if (typeof full.born?.year === "number") {
						base.age = season - full.born.year;
					}
					// Drafted (or undrafted) in the previous offseason: his first
					// season is this one.
					if (full.draft?.year === season - 1) {
						base.rookie = true;
					}
					const careerRaw = playerCareer(full, season);
					if (careerRaw) {
						const career: RecapCareerSeason[] = [];
						for (const c of careerRaw) {
							const teams: string[] = [];
							for (const tid of c.tids) {
								teams.push(await abbrevBySeasonTid(tid, c.season));
							}
							const { tids, ...rest } = c;
							void tids;
							career.push({ ...rest, teams });
						}
						base.career = career;
					}
				}
				players.push(base);
			}

			teams.push({
				tid: t.tid,
				dateline: await schoolDateline(t.tid),
				region: info?.region ?? "",
				name: info?.name ?? "Team",
				abbrev: info?.abbrev ?? "???",
				pts: t.pts,
				players,
				// Records, streaks, last-10, and seeds are meaningless for the two
				// one-off All-Star squads, so leave them off that game's blocks.
				record: allStar
					? undefined
					: regularSeasonRecordAsOf(t.tid, game.day ?? day, allGames),
				ptsQtrs: Array.isArray(t.ptsQtrs) ? t.ptsQtrs : undefined,
				last10: allStar ? undefined : await last10For(t.tid, game.day ?? day),
				streak: allStar ? undefined : streakFor(t.tid, game.day ?? day),
				streakBefore: allStar
					? undefined
					: streakFor(t.tid, (game.day ?? day) - 1),
				injuries: injuries.length > 0 ? injuries : undefined,
				seed: playoffs ? seedOf(t.tid) : undefined,
			});
		}

		// A play-in game is a playoff game, but its matchup lives in playIns, not
		// series - classify it first so we tag it as play-in rather than looking
		// (and failing) to find it as a normal series game.
		const playIn = playoffs ? await playInForGame(game) : undefined;

		// The pregame spread (same number ScoreBox showed), so the recap knows who
		// was favored and can frame an upset/blowout against expectations. Games
		// store it at sim time now - the synergy input can't be rebuilt from a box
		// score - so only legacy games re-derive the ovr-only line.
		let spread: RecapGame["spread"];
		const rawSpread =
			game.spread ??
			getGameSpread({
				ovr0: game.teams[0].ovr,
				ovr1: game.teams[1].ovr,
				homeCourtAdvantage: g.get("homeCourtAdvantage"),
				neutralSite: !!game.neutralSite,
				numPeriods: game.numPeriods ?? g.get("numPeriods"),
				quarterLength: g.get("quarterLength"),
				playoffs,
			});
		if (rawSpread !== undefined) {
			// > 0 → home (teams[0]) favored; < 0 → away favored; 0 → pick'em.
			// Rounded because this number gets SPOKEN - "13-point underdogs" -
			// and a quoted line is a half point. play.ts rounds what it stores
			// now, but games simmed before it did carry a raw float, and a recap
			// reading one of those would otherwise read out all seventeen
			// decimals of it.
			const points = roundHalf(rawSpread);
			spread =
				points >= 0
					? { favTid: game.teams[0].tid, points }
					: { favTid: game.teams[1].tid, points: -points };
		}

		const series = playoffs && !playIn ? await seriesForGame(game) : undefined;
		if (series && series.round === series.numRounds) {
			// The Finals carry the franchises' championship pasts.
			for (const t of teams) {
				t.titleHistory = await titleHistoryFor(t.tid, season);
			}
		}
		result.push({
			gid: game.gid,
			day: game.day ?? day,
			overtimes: game.overtimes ?? 0,
			winnerTid: game.won.tid,
			...(typeof game.won.sPts === "number" &&
			typeof game.lost.sPts === "number" &&
			game.won.pts === game.lost.pts
				? { shootout: { won: game.won.sPts, lost: game.lost.sPts } }
				: {}),
			playoffs,
			teams,
			series,
			playIn,
			// No betting line for an exhibition; the All-Star payload replaces it.
			spread: allStar ? undefined : spread,
			clutchPlays: Array.isArray(game.clutchPlays) ? game.clutchPlays : [],
			flow: game.flow,
			runs: allStar ? undefined : runsOf(game),
			...(typeof game.date === "string" ? { date: game.date } : {}),
			...(game.neutralSite ? { neutral: true as const } : {}),
			...(game.site
				? { siteDateline: townDateline(game.site.city, game.site.state ?? "") }
				: {}),
			seasonGames: allStar ? undefined : g.get("numGames"),
			allStar: allStar ? allStarPayload() : undefined,
			...(g.get("gender") === "female" ? { gender: "female" as const } : {}),
		});
	}

	// Days (with completed games) still missing a WHOLE-DAY recap - the day's
	// anchor game (lowest gid of the day) has no dayNote - oldest first (FIFO),
	// capped. Computed over ALL completed days in the season, NOT just the ones
	// with note-less games, so a day whose games are already all game-recapped
	// (e.g. an early day recapped before its day recap existed) still gets its day
	// recap backfilled.
	const completedByDay = new Map<number, typeof allGames>();
	for (const game of allGames) {
		if (!game.won || !game.lost) {
			continue;
		}
		const d = game.day ?? 0;
		const arr = completedByDay.get(d) ?? [];
		arr.push(game);
		completedByDay.set(d, arr);
	}
	// The days whose full game data is in the detailed blocks this run.
	const detailedDays = new Set(result.map((game) => game.day));
	// Request a day recap for a missing-dayNote day only when we actually have its
	// material: it's detailed above (write from full data), OR all its games are
	// already game-recapped (a backfill day - write from the compact slate below).
	// A day that's note-less but not yet detailed is DEFERRED - it'll be detailed
	// and recapped on a later run, so we don't write it a thin recap now.
	const dayRecapDays = [...completedByDay.keys()]
		.sort((a, b) => a - b)
		.filter((d) => {
			const dayGames = completedByDay.get(d)!;
			const anchor = dayGames.reduce((a, b) => (a.gid <= b.gid ? a : b));
			if (anchor.dayNote !== undefined) {
				return false;
			}
			const fullyRecapped = dayGames.every(
				(game) => (game as any).note !== undefined,
			);
			return detailedDays.has(d) || fullyRecapped;
		})
		.slice(0, RECAP_MAX_DAYS);

	// For any of those days whose games are NOT detailed above (the fully-recapped
	// backfill days), hand the AI a compact results slate so it still has material.
	const teamName = async (tid: number): Promise<string> => {
		const info = await teamInfo(tid);
		return info ? `${info.region} ${info.name}` : "???";
	};
	const topScorer = (team: any): { name: string; pts: number } | undefined => {
		let best: { name: string; pts: number } | undefined;
		for (const p of (team?.players ?? []) as any[]) {
			if (
				p &&
				typeof p.pts === "number" &&
				p.name &&
				(!best || p.pts > best.pts)
			) {
				best = { name: cleanName(p.name), pts: p.pts };
			}
		}
		return best;
	};
	const daySlates: RecapDaySlate[] = [];
	for (const d of dayRecapDays) {
		if (detailedDays.has(d)) {
			continue;
		}
		const dayGames = [...completedByDay.get(d)!].sort((a, b) => a.gid - b.gid);
		const slateGames: RecapDaySlate["games"] = [];
		for (const game of dayGames) {
			const home = game.teams[0];
			const away = game.teams[1];
			const homeName = await teamName(home.tid);
			const awayName = await teamName(away.tid);
			slateGames.push({
				away: awayName,
				home: homeName,
				awayPts: away.pts,
				homePts: home.pts,
				winner: game.won.tid === home.tid ? homeName : awayName,
				topAway: topScorer(away),
				topHome: topScorer(home),
			});
		}
		daySlates.push({ day: d, games: slateGames });
	}

	// The full standings, split by conference, AS OF each day a recap is needed -
	// so a day recap can talk about the playoff picture as it stood that day.
	const standingsByDay: RecapDayStandings[] = [];
	for (const d of dayRecapDays) {
		standingsByDay.push(await computeStandingsAsOf(season, d, allGames));
	}

	return { games: result, dayRecapDays, daySlates, standingsByDay };
};

// Shared machinery for the always-on auto recaps. These build a RecapGame from a
// completed game (box score + records, streaks, entering averages, injuries, and,
// in the postseason, series/play-in state) and run it through getAutoRecap /
// getAutoDayRecap. They render automatically under each game card and as the day
// recap; the "Copy AI Prompt" flow above stays the on-demand upgrade (it reads the
// real game.note/dayNote, which auto recaps never touch, so a filed AI/human note
// always wins). Generated fresh on each view (deterministic, so stable) and never
// written to the database. Career lines - which only the AI prompt uses - are
// skipped to avoid the per-player lookups they'd cost.
// (`games`: the season's games to go by when not the pro league's - a
// college game's, its two schools' games, saved as pro games.)
// (`college`: the games are a college season's - schools, a postseason that
// counts in each school's record and season, read here as regular-season
// games and told as tournament games from their `college` part.)
// (`heldBack`: games still being played live on this screen - as if they
// hadn't tipped yet, in every number a recap reads.)
const createAutoRecapContext = async (
	season: number,
	games?: Game[],
	college = false,
	heldBack: readonly Game[] = [],
) => {
	const held = new Set(heldBack.map((game) => game.gid));
	const allGames = college
		? (games ?? []).map((game) => {
				if (!game.playoffs) {
					return game;
				}
				const copy = { ...game };
				delete copy.playoffs;
				return copy;
			})
		: (games ?? (await idb.merged.games.getAll({ season }))).filter(
				(game) => !held.has(game.gid),
			);
	const collegeContext = college
		? await makeCollegeRecapContext(season, allGames as any)
		: undefined;

	const allStars = await idb.merged.allStars.get(season);
	const isAllStarGame = (game: { teams: { tid: number }[] }): boolean =>
		game.teams[0]?.tid === -1 && game.teams[1]?.tid === -2;
	const allStarPayload = (): RecapGame["allStar"] => {
		if (!allStars) {
			return {};
		}
		const contest = (
			c: { players: { name: string }[]; winner?: number } | undefined,
		): { winner?: string; players: string[] } | undefined => {
			if (!c) {
				return undefined;
			}
			return {
				winner:
					typeof c.winner === "number" ? c.players[c.winner]?.name : undefined,
				players: c.players.map((p) => p.name),
			};
		};
		return {
			mvp: allStars.mvp?.name,
			dunk: contest(allStars.dunk),
			three: contest(allStars.three),
			teamNames: allStars.teamNames,
		};
	};

	// Every player's box line from every completed game this season, for the
	// entering-this-game averages, highs, counts and streaks (see
	// enteringAverages, playerEntering). Not the All-Star Game's: it is no
	// game of his season - a 40-point All-Star night was standing as his
	// season high - and his player page leaves it out too.
	const linesByPid = new Map<number, PlayerGameLine[]>();
	for (const game of allGames) {
		if (!game.won || !game.lost || isAllStarGame(game)) {
			continue;
		}
		for (const [i, t] of game.teams.entries()) {
			const oppTid = game.teams[1 - i]?.tid;
			for (const p of (t as any).players ?? []) {
				if ((p?.min ?? 0) > 0 && typeof p?.pid === "number") {
					const arr = linesByPid.get(p.pid) ?? [];
					arr.push({
						day: game.day ?? 0,
						gid: game.gid,
						playoffs: !!game.playoffs,
						tid: t.tid,
						...(typeof oppTid === "number" ? { oppTid } : {}),
						row: { ...p, gp: 1 },
					});
					linesByPid.set(p.pid, arr);
				}
			}
		}
	}
	const teamGames = gamesByTeam(allGames);

	const teamInfoCache = new Map<
		number,
		{ region: string; name: string; abbrev: string } | undefined
	>();
	const teamInfo = async (tid: number) => {
		if (!teamInfoCache.has(tid)) {
			teamInfoCache.set(tid, await getTeamInfoBySeason(tid, season));
		}
		return teamInfoCache.get(tid);
	};
	const abbrevOf = async (tid: number) =>
		(await teamInfo(tid))?.abbrev ?? "???";

	const last10For = async (
		tid: number,
		upToDay: number,
	): Promise<RecapLast10Game[]> => {
		const teamGames = allGames
			.filter(
				(game) =>
					game.won &&
					game.lost &&
					(game.day ?? 0) <= upToDay &&
					(game.teams[0].tid === tid || game.teams[1].tid === tid),
			)
			.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid)
			.slice(0, 10);
		const out: RecapLast10Game[] = [];
		for (const game of teamGames) {
			const home = game.teams[0].tid === tid;
			const mine = home ? game.teams[0] : game.teams[1];
			const opp = home ? game.teams[1] : game.teams[0];
			out.push({
				opp: await abbrevOf(opp.tid),
				home,
				won: game.won!.tid === tid,
				pts: mine.pts,
				oppPts: opp.pts,
			});
		}
		return out;
	};

	const streakFor = (
		tid: number,
		upToDay: number,
	): { won: boolean; count: number } | undefined => {
		const teamGames = allGames
			.filter(
				(game) =>
					game.won &&
					game.lost &&
					(game.day ?? 0) <= upToDay &&
					(game.teams[0].tid === tid || game.teams[1].tid === tid),
			)
			.sort((a, b) => (b.day ?? 0) - (a.day ?? 0) || b.gid - a.gid);
		if (teamGames.length === 0) {
			return undefined;
		}
		const won = teamGames[0]!.won!.tid === tid;
		let count = 0;
		for (const game of teamGames) {
			if ((game.won!.tid === tid) === won) {
				count += 1;
			} else {
				break;
			}
		}
		return { won, count };
	};

	const playoffSeries = await idb.cache.playoffSeries.get(season);
	const numGamesPlayoffSeries = g.get("numGamesPlayoffSeries", season);
	const seriesForGame = async (game: any): Promise<RecapSeries | undefined> => {
		if (!playoffSeries || !Array.isArray(playoffSeries.series)) {
			return undefined;
		}
		const [tidA, tidB] = [game.teams[0].tid, game.teams[1].tid];
		for (let round = playoffSeries.series.length - 1; round >= 0; round--) {
			const matchups = playoffSeries.series[round];
			if (!matchups) {
				continue;
			}
			for (const matchup of matchups) {
				const home = matchup?.home;
				const away = matchup?.away;
				if (!home || !away) {
					continue;
				}
				const byGid = matchup.gids?.includes(game.gid);
				const byTid =
					(home.tid === tidA && away.tid === tidB) ||
					(home.tid === tidB && away.tid === tidA);
				if (byGid || byTid) {
					const { homeWon, awayWon } = seriesWinsBefore(
						game.gid,
						home.tid,
						away.tid,
						matchup.gids,
						allGames,
					);
					return {
						round: round + 1,
						numRounds: playoffSeries.series.length,
						bestOf: numGamesPlayoffSeries?.[round],
						homeAbbrev: home.abbrev ?? (await abbrevOf(home.tid)),
						awayAbbrev: away.abbrev ?? (await abbrevOf(away.tid)),
						homeSeed: home.seed,
						awaySeed: away.seed,
						homeWon,
						awayWon,
					};
				}
			}
		}
		return undefined;
	};
	const playInForGame = async (game: any): Promise<RecapPlayIn | undefined> => {
		const playIns = playoffSeries?.playIns;
		if (!Array.isArray(playIns)) {
			return undefined;
		}
		const [tidA, tidB] = [game.teams[0].tid, game.teams[1].tid];
		for (const playIn of playIns) {
			for (let j = 0; j < playIn.length; j++) {
				const matchup: any = playIn[j];
				const home = matchup?.home;
				const away = matchup?.away;
				if (!home || !away) {
					continue;
				}
				const byGid = matchup.gids?.includes(game.gid);
				const byTid =
					(home.tid === tidA && away.tid === tidB) ||
					(home.tid === tidB && away.tid === tidA);
				if (byGid || byTid) {
					const kind = j === 0 ? "seed7v8" : j === 1 ? "seed9v10" : "final";
					let prizeSeed: number | undefined;
					if (kind === "seed7v8") {
						prizeSeed = Math.min(home.seed, away.seed);
					} else if (kind === "final") {
						prizeSeed = playIn[0]?.away?.seed;
					}
					return {
						kind,
						homeAbbrev: home.abbrev ?? (await abbrevOf(home.tid)),
						awayAbbrev: away.abbrev ?? (await abbrevOf(away.tid)),
						homeSeed: home.seed,
						awaySeed: away.seed,
						prizeSeed,
					};
				}
			}
		}
		return undefined;
	};
	const seedOf = (tid: number): number | undefined => {
		if (!playoffSeries || !Array.isArray(playoffSeries.series)) {
			return undefined;
		}
		for (const matchups of playoffSeries.series) {
			for (const matchup of matchups ?? []) {
				if (matchup?.home?.tid === tid) {
					return matchup.home.seed;
				}
				if (matchup?.away?.tid === tid) {
					return matchup.away?.seed;
				}
			}
		}
		return undefined;
	};

	// What the writer knows before the game starts - see recapContext.ts. The
	// schedule gives the next game and the meetings still to come; the standings
	// are computed once per day and shared by every game on it; career totals
	// are read once per player.
	let scheduleRows: ContextScheduleRow[] = [];
	try {
		scheduleRows = (
			(college
				? season === g.get("season")
					? await idb.cache.collegeSchedule()
					: []
				: await idb.cache.schedule.getAll()) as any[]
		).filter((row) => typeof row?.day === "number");
	} catch {
		scheduleRows = [];
	}
	const gamesByTid = new Map<number, typeof allGames>();
	for (const game of allGames) {
		for (const t of game.teams) {
			const arr = gamesByTid.get(t.tid) ?? [];
			arr.push(game);
			gamesByTid.set(t.tid, arr);
		}
	}
	const teamGamesOf = (tid: number) => gamesByTid.get(tid) ?? [];
	const standingsMemo = new Map<number, Promise<RecapDayStandings>>();
	const standingsOn = (day: number) => {
		let pending = standingsMemo.get(day);
		if (!pending) {
			pending = computeStandingsAsOf(season, day, allGames, heldBack);
			standingsMemo.set(day, pending);
		}
		return pending;
	};
	type CareerTotals = CountingTotals & { gp: number };
	const careerTotalsCache = new Map<number, CareerTotals | undefined>();
	const careerTotalsFor = async (pid: number) => {
		if (!careerTotalsCache.has(pid)) {
			let totals: CareerTotals | undefined;
			try {
				const p = await idb.cache.players.get(pid);
				totals =
					p && careerOnFile(p, season, g.get("startingSeason"))
						? pastSeasonTotals(p, season)
						: undefined;
			} catch {
				totals = undefined;
			}
			careerTotalsCache.set(pid, totals);
		}
		return careerTotalsCache.get(pid);
	};
	// The full player row, for the handful of men a recap says more about
	// than their line: his age, his first season, his past seasons.
	const fullPlayerCache = new Map<number, any>();
	const fullPlayerFor = async (pid: number) => {
		if (!fullPlayerCache.has(pid)) {
			let full: any;
			try {
				full = await idb.cache.players.get(pid);
			} catch {
				full = undefined;
			}
			fullPlayerCache.set(pid, full);
		}
		return fullPlayerCache.get(pid);
	};

	// The race: who is seeded together, and how many spots each group has.
	let raceRules:
		| Promise<{ byConf: boolean; direct: number; reach: number } | undefined>
		| undefined;
	const raceRulesOf = () => {
		raceRules ??= raceRulesFor(season);
		return raceRules;
	};
	const raceGroups = async (day: number): Promise<RaceRow[][]> => {
		const st = await standingsOn(day);
		const rules = await raceRulesOf();
		const groups = st.confs.map((c) =>
			c.teams.flatMap((t) =>
				typeof t.tid === "number"
					? [{ tid: t.tid, won: t.won, lost: t.lost }]
					: [],
			),
		);
		return rules?.byConf ? groups : [groups.flat()];
	};
	const raceOf = async (
		tid: number,
		day: number,
	): Promise<StandingsNews | undefined> => {
		const rules = await raceRulesOf();
		if (!rules) {
			return undefined;
		}
		const news = standingsNewsOf(
			tid,
			await raceGroups(day - 1),
			await raceGroups(day),
			{ numGames: g.get("numGames"), direct: rules.direct, reach: rules.reach },
		);
		const conf = rules.byConf
			? (await standingsOn(day)).confs.find((c) =>
					c.teams.some((t) => t.tid === tid),
				)?.name
			: undefined;
		return news && conf ? { ...news, conf } : news;
	};
	const moveOf = async (
		move: TeamMove | undefined,
	): Promise<RecapMove | undefined> => {
		if (!move) {
			return undefined;
		}
		const info = await teamInfo(move.fromTid);
		return info ? { ...move, region: info.region, name: info.name } : undefined;
	};
	// His career, his draft and his moves - for the men looked up in full.
	const addCareer = async (
		base: RecapPlayer,
		full: any,
		tid: number,
		game: any,
	) => {
		const lines = linesByPid.get(base.pid) ?? [];
		const day = game.day ?? 0;
		const past = playerPast(
			full,
			season,
			g.get("startingSeason"),
			lines,
			game.gid,
			day,
		);
		if (past) {
			base.past = past;
		}
		const draft = draftSlotOf(full, season);
		if (draft) {
			base.draft = draft;
		}
		const newTeam = await moveOf(
			newTeamOf(full, tid, season, lines, game.gid, day),
		);
		if (newTeam) {
			base.newTeam = newTeam;
		}
		const oppTid = game.teams.find((x: any) => x.tid !== tid)?.tid;
		if (typeof oppTid === "number") {
			const former = await moveOf(
				formerTeamOf(full, tid, oppTid, season, lines, game.gid, day),
			);
			if (former) {
				base.formerTeam = former;
			}
		}
	};

	// A school's season in games: those played and those still on its
	// schedule (the longer of the two schools').
	const collegeSeasonGames = (teams: RecapTeam[]) => {
		let most = 0;
		for (const t of teams) {
			const n =
				teamGamesOf(t.tid).filter((x) => x.won && x.lost).length +
				scheduleRows.filter(
					(row) => row.homeTid === t.tid || row.awayTid === t.tid,
				).length;
			most = Math.max(most, n);
		}
		return most > 0 ? most : undefined;
	};

	const buildRecapGame = async (
		game: any,
		effectiveDay: number,
	): Promise<RecapGame> => {
		const playoffs = !!game.playoffs;
		const allStar = isAllStarGame(game);

		const teams = [] as unknown as [RecapTeam, RecapTeam];
		for (const t of game.teams) {
			const info = await teamInfo(t.tid);
			const allPlayers = Array.isArray(t.players) ? t.players : [];

			const injuries: RecapInjuryOut[] = allPlayers
				.filter(
					(p: any) =>
						(p?.min ?? 0) === 0 && p?.injury && p.injury.gamesRemaining > 0,
				)
				.map((p: any) => ({
					name: String(p?.name ?? "Unknown"),
					type: String(p.injury.type ?? "injury"),
					gamesRemaining: p.injury.gamesRemaining ?? 0,
					...injuredUsage(
						linesByPid,
						teamGames.get(t.tid) ?? [],
						p?.pid,
						game.gid,
						game.day ?? effectiveDay,
					),
				}));

			const played = allPlayers.filter((p: any) => (p?.min ?? 0) > 0);
			// The men worth the fuller look: the top handful by scoring.
			const topByPts = new Set(
				[...played]
					.sort((a: any, b: any) => (b?.pts ?? 0) - (a?.pts ?? 0))
					.slice(0, 6)
					.map((p: any) => p.pid),
			);
			const players: RecapPlayer[] = [];
			for (const p of played) {
				const base: RecapPlayer = {
					name: String(p?.name ?? "Unknown"),
					pid: p?.pid,
					min: Math.round(p?.min ?? 0),
					pts: p?.pts ?? 0,
					reb: (p?.orb ?? 0) + (p?.drb ?? 0),
					ast: p?.ast ?? 0,
					stl: p?.stl ?? 0,
					blk: p?.blk ?? 0,
					tov: p?.tov ?? 0,
					fg: p?.fg ?? 0,
					fga: p?.fga ?? 0,
					tp: p?.tp ?? 0,
					tpa: p?.tpa ?? 0,
					ft: p?.ft ?? 0,
					fta: p?.fta ?? 0,
					pf: p?.pf ?? 0,
					pm: typeof p?.pm === "number" ? p.pm : undefined,
					...(typeof p?.orb === "number" ? { orb: p.orb } : {}),
					injury:
						p?.injury && (p.injury.newThisGame || p.injury.playingThrough)
							? {
									type: String(p.injury.type ?? "injury"),
									gamesRemaining: p.injury.gamesRemaining ?? 0,
									newThisGame: !!p.injury.newThisGame,
									playingThrough: !!p.injury.playingThrough,
									...calendarInjury(p.injury),
								}
							: undefined,
				};
				if (typeof p?.pid === "number") {
					const lines = linesByPid.get(p.pid) ?? [];
					base.seasonAvg = enteringAverages(
						lines,
						game.gid,
						game.day ?? effectiveDay,
						false,
					);
					// This is the path every recap the app shows comes through,
					// and it never looked the man up in full: his career arc, his
					// age and his rookie season were written for a builder the
					// day recap does not use.
					const fullAll = topByPts.has(p.pid)
						? await fullPlayerFor(p.pid)
						: undefined;
					// (His career at this game's level: a pro's college seasons
					// aren't part of it.)
					const full = fullAll?.stats
						? atLevel(fullAll, isSchoolTid(t.tid) ? "college" : "pro")
						: fullAll;
					if (full) {
						if (typeof full.born?.year === "number") {
							base.age = season - full.born.year;
						}
						if (full.draft?.year === season - 1) {
							base.rookie = true;
						}
						const careerRaw = playerCareer(full, season);
						if (careerRaw) {
							base.career = careerRaw.map(({ tids, ...rest }) => {
								void tids;
								return rest;
							});
						}
						if (!playoffs && !allStar) {
							await addCareer(base, full, t.tid, game);
						}
						if (college) {
							const year = classYearOf(full, season);
							if (year) {
								base.classYear = year;
							}
							const from = transferredFrom(full, season);
							if (from !== undefined) {
								const fromInfo = await teamInfo(schoolTidOf(from));
								if (fromInfo) {
									base.transferFrom = {
										region: fromInfo.region,
										name: fromInfo.name,
									};
								}
							}
						}
					}
					if (playoffs) {
						base.playoffAvg = enteringAverages(
							lines,
							game.gid,
							game.day ?? effectiveDay,
							true,
						);
					}
					if (!allStar) {
						const day2 = game.day ?? effectiveDay;
						const entering = playerEntering(lines, game.gid, day2, playoffs);
						base.entering = entering;
						if (typeof p?.gs === "number") {
							base.starter = p.gs > 0;
						}
						if (!playoffs) {
							const after = addTotals(entering.totals, boxTotals(base));
							const career = await careerTotalsFor(p.pid);
							base.milestone =
								(career
									? careerMilestone(
											addTotals(career, entering.totals),
											addTotals(career, after),
										)
									: undefined) ?? seasonMilestone(entering.totals, after);
						}
						base.returnFrom = returnFromAbsence(
							p.pid,
							t.tid,
							game.gid,
							day2,
							teamGamesOf(t.tid),
						);
						if (!playoffs) {
							const oppTid = game.teams.find(
								(other: any) => other.tid !== t.tid,
							)?.tid;
							if (typeof oppTid === "number") {
								base.vsOpponent = playerVsOpponent(
									p.pid,
									t.tid,
									oppTid,
									game.gid,
									day2,
									teamGamesOf(t.tid),
								);
							}
						}
					}
				}
				players.push(base);
			}

			teams.push({
				tid: t.tid,
				dateline: await schoolDateline(t.tid),
				region: info?.region ?? "",
				name: info?.name ?? "Team",
				abbrev: info?.abbrev ?? "???",
				pts: t.pts,
				players,
				record: allStar
					? undefined
					: regularSeasonRecordAsOf(t.tid, game.day ?? effectiveDay, allGames),
				ptsQtrs: Array.isArray(t.ptsQtrs) ? t.ptsQtrs : undefined,
				last10: allStar
					? undefined
					: await last10For(t.tid, game.day ?? effectiveDay),
				streak: allStar
					? undefined
					: streakFor(t.tid, game.day ?? effectiveDay),
				streakBefore: allStar
					? undefined
					: streakFor(t.tid, (game.day ?? effectiveDay) - 1),
				injuries: injuries.length > 0 ? injuries : undefined,
				seed: playoffs ? seedOf(t.tid) : undefined,
			});
		}

		if (!allStar) {
			const day2 = game.day ?? effectiveDay;
			for (const [i, team] of teams.entries()) {
				const opp = teams[1 - i]!;
				const mine = teamGamesOf(team.tid);
				const records = homeAwayRecords(team.tid, day2, mine);
				team.homeRecord = records.home;
				team.awayRecord = records.away;
				const next = nextGameFor(team.tid, game.gid, day2, mine, scheduleRows);
				if (next) {
					const info = await teamInfo(next.oppTid);
					team.nextGame = {
						...next,
						daysAway: next.day - day2,
						oppName: info?.name ?? "",
						oppAbbrev: info?.abbrev ?? "???",
						...(info?.region ? { oppRegion: info.region } : {}),
					};
				}
				if (playoffs) {
					const soFar = seriesSoFar(team.tid, opp.tid, game.gid, day2, mine);
					if (soFar.length > 0) {
						team.seriesSoFar = soFar;
					}
				}
				if (!playoffs) {
					team.norm = scoringNorm(team.tid, game.gid, day2, mine);
					team.seasonSeries = seasonSeries(
						team.tid,
						opp.tid,
						game.gid,
						day2,
						mine,
						scheduleRows,
					);
					team.seasonHighs = teamSeasonHighs(team.tid, game, allGames);
					const stretch = stretchOf(
						team.tid,
						game.gid,
						mine,
						g.get("phase") === PHASE.REGULAR_SEASON ? scheduleRows : [],
					);
					if (stretch) {
						team.stretch = stretch;
					}
					const race = college ? undefined : await raceOf(team.tid, day2);
					if (race) {
						team.race = race;
					}
					const after = college
						? undefined
						: standingOf(await standingsOn(day2), team.tid);
					if (after) {
						const before = standingOf(await standingsOn(day2 - 1), team.tid);
						team.standing = {
							...after,
							rankBefore: before?.rank,
							gbBefore: before?.gb,
						};
					}
				}
			}
		}

		const playIn = playoffs ? await playInForGame(game) : undefined;

		let spread: RecapGame["spread"];
		// Stored at sim time when available (synergy-aware); re-derived ovr-only
		// for legacy games.
		const rawSpread =
			game.spread ??
			getGameSpread({
				ovr0: game.teams[0].ovr,
				ovr1: game.teams[1].ovr,
				homeCourtAdvantage: g.get("homeCourtAdvantage"),
				neutralSite: !!game.neutralSite,
				numPeriods: game.numPeriods ?? g.get("numPeriods"),
				quarterLength: g.get("quarterLength"),
				playoffs,
			});
		if (rawSpread !== undefined) {
			// A half point, because it gets spoken - see the other site above.
			const points = roundHalf(rawSpread);
			spread =
				points >= 0
					? { favTid: game.teams[0].tid, points }
					: { favTid: game.teams[1].tid, points: -points };
		}

		const series = playoffs && !playIn ? await seriesForGame(game) : undefined;
		if (series && series.round === series.numRounds) {
			for (const t of teams) {
				t.titleHistory = await titleHistoryFor(t.tid, season);
			}
		}
		// A college game's rank, conference, standing and tournament.
		const collegeInfo = await collegeContext?.build(game);
		if (collegeInfo) {
			for (const [i, t] of teams.entries()) {
				const c = collegeInfo.teams[i];
				if (c && Object.keys(c).length > 0) {
					t.college = c;
				}
			}
			// Two Tigers: each by its school, "the Starkville Tigers".
			if (
				teams.length === 2 &&
				teams[0]!.name &&
				teams[0]!.name === teams[1]!.name
			) {
				for (const t of teams) {
					if (t.region) {
						t.name = `${t.region} ${t.name}`;
					}
				}
			}
		}
		return {
			gid: game.gid,
			day: game.day ?? effectiveDay,
			overtimes: game.overtimes ?? 0,
			winnerTid: game.won.tid,
			...(typeof game.won.sPts === "number" &&
			typeof game.lost.sPts === "number" &&
			game.won.pts === game.lost.pts
				? { shootout: { won: game.won.sPts, lost: game.lost.sPts } }
				: {}),
			playoffs,
			teams,
			series,
			playIn,
			spread: allStar ? undefined : spread,
			clutchPlays: Array.isArray(game.clutchPlays) ? game.clutchPlays : [],
			flow: game.flow,
			runs: allStar ? undefined : runsOf(game),
			...(typeof game.date === "string" ? { date: game.date } : {}),
			...(game.neutralSite ? { neutral: true as const } : {}),
			...(game.site
				? { siteDateline: townDateline(game.site.city, game.site.state ?? "") }
				: {}),
			seasonGames: allStar
				? undefined
				: college
					? collegeSeasonGames(teams)
					: g.get("numGames"),
			...(collegeInfo ? { college: collegeInfo.game } : {}),
			allStar: allStar ? allStarPayload() : undefined,
			...(g.get("gender") === "female" ? { gender: "female" as const } : {}),
		};
	};

	return { allGames, buildRecapGame, scheduleRows };
};

// The full standings, split by conference, AS OF a given day - the league
// context a day recap needs, and the league hub's table. The Standings page's
// own: each team's season row and BBGM's order (orderTeams: the tiebreakers,
// the division leaders), with the games after that day, and any still being
// played live on this screen (`heldBack`, pages only), taken back out of
// copies of the rows as the page takes a live game out (liveGameShown.ts).
// `allGames`: the season's games, those through the day the ones counted.
export const computeStandingsAsOf = async (
	season: number,
	day: number,
	allGames: Game[],
	heldBack: Iterable<Game> = [],
): Promise<RecapDayStandings> => {
	const confs = g.get("confs", season);
	// 2^rounds seeds, less the byes, split between the conferences - the same
	// arithmetic genPlayoffSeries uses to build the bracket.
	const rounds = Math.max(
		1,
		(g.get("numGamesPlayoffSeries", season) ?? []).length,
	);
	const playoffSpots = Math.max(
		1,
		Math.round(
			(2 ** rounds - g.get("numPlayoffByes", season)) /
				Math.max(1, confs.length),
		),
	);
	// The lines the Standings page draws under a conference's places: the
	// last playoff seed, and above it the last spot clear of the play-in.
	const byConf = await getPlayoffsByConf(season);
	const { maxPlayoffSeed, maxPlayoffSeedNoPlayIn } = await getMaxPlayoffSeed(
		season,
		byConf,
	);
	const lines =
		(byConf !== false || confs.length === 1) && maxPlayoffSeed > 0
			? [...new Set([maxPlayoffSeedNoPlayIn, maxPlayoffSeed])].filter(
					(n) => n > 0,
				)
			: [];

	const pro = (game: Game) =>
		game.teams.every((t) => t.tid >= 0 && !isSchoolTid(t.tid));
	const later = new Map<number, Game>();
	for (const game of allGames) {
		if (!game.playoffs && (game.day ?? 0) > day && pro(game)) {
			later.set(game.gid, game);
		}
	}
	for (const game of heldBack) {
		if (!game.playoffs && pro(game)) {
			later.set(game.gid, game);
		}
	}
	const seasonRows = await idb.merged.teamSeasons.getAll({ season });
	const shown =
		later.size > 0
			? buildLiveShown({
					games: [...later.values()],
					season,
					otlSetting: !!g.get("otl", season),
					divByTid: new Map(seasonRows.map((ts) => [ts.tid, ts.did])),
					confByTid: new Map(seasonRows.map((ts) => [ts.tid, ts.cid])),
					seasonGames: () => allGames,
					playoffSeries: undefined,
				})
			: undefined;
	const teams = await getFormattedAll({
		attrs: ["tid"],
		seasonAttrs: [...ORDER_TEAMS_SEASON_ATTRS, "abbrev", "region", "name"],
		stats: ORDER_TEAMS_STATS,
		season,
		showNoStats: true,
		...(shown ? { liveShown: shown } : {}),
	});

	return {
		day,
		playoffSpots,
		...(lines.length > 0 ? { lines } : {}),
		confs: await Promise.all(
			confs.map(async (conf) => {
				const ordered = await orderTeams(
					teams.filter((t) => t.seasonAttrs.cid === conf.cid),
					teams,
					{ season, ...(shown ? { liveShown: shown } : {}) },
				);
				const leader = ordered[0]?.seasonAttrs;
				return {
					name: conf.name,
					teams: ordered.map((t, i) => {
						const { won, lost } = t.seasonAttrs;
						const streak = regularSeasonStreakAsOf(t.tid, day, allGames);
						return {
							rank: i + 1,
							tid: t.tid,
							abbrev: t.seasonAttrs.abbrev,
							region: t.seasonAttrs.region,
							name: t.seasonAttrs.name,
							won,
							lost,
							gb: leader ? (leader.won - won + (lost - leader.lost)) / 2 : 0,
							...(streak ? { streak } : {}),
						};
					}),
				};
			}),
		),
	};
};

// The standings after a night, with what the night's closing sections need:
// each team's place the day before, the season's length and the race's
// lines.
export const nightStandings = async (
	season: number,
	day: number,
	allGames: Game[],
	heldBack: readonly Game[] = [],
): Promise<RecapDayStandings> => {
	const after = await computeStandingsAsOf(season, day, allGames, heldBack);
	const before = await computeStandingsAsOf(
		season,
		day - 1,
		allGames,
		heldBack,
	);
	const rankBefore = new Map<number, number>();
	for (const conf of before.confs) {
		for (const t of conf.teams) {
			if (t.tid !== undefined && t.won + t.lost > 0) {
				rankBefore.set(t.tid, t.rank);
			}
		}
	}
	const race = await raceRulesFor(season);
	return {
		...after,
		numGames: g.get("numGames", season),
		...(race ? { race } : {}),
		confs: after.confs.map((conf) => ({
			...conf,
			teams: conf.teams.map((t) => {
				const r = t.tid === undefined ? undefined : rankBefore.get(t.tid);
				return r === undefined ? t : { ...t, rankBefore: r };
			}),
		})),
	};
};

// Every completed game on a league day, each with its auto recap (keyed by gid),
// plus an auto recap for the whole day. Used by the Daily Schedule.
// Every completed game of one day, built into the shape a recap is written
// from. Exported because the recaps are only as good as this is: a corpus run
// holds each number in the finished prose against the box score it came out of
// (see recapCorpus.test.ts), and that needs both halves.
export const recapGamesForDay = async ({
	season,
	day,
	heldBack,
	games: seasonGames,
}: {
	season: number;
	day: number;
	// Games still being played live on this screen (see liveGameGate.ts).
	heldBack?: readonly Game[];
	// The season's, if they've been read already.
	games?: Game[];
}): Promise<RecapGame[]> => {
	const ctx = await createAutoRecapContext(
		season,
		seasonGames,
		false,
		heldBack,
	);
	const dayGames = ctx.allGames
		.filter((game) => (game.day ?? 0) === day && game.won && game.lost)
		.sort((a, b) => a.gid - b.gid);
	const games: RecapGame[] = [];
	for (const game of dayGames) {
		games.push(await ctx.buildRecapGame(game, day));
	}
	return games;
};

// Some of a season's completed games as recaps read them, from one context,
// each with its written recap (the News Feed's, on several nights).
export const recapGamesOf = async ({
	season,
	gids,
	heldBack,
}: {
	season: number;
	gids: ReadonlySet<number>;
	heldBack?: readonly Game[];
}): Promise<{ games: RecapGame[]; notes: Map<number, string> }> => {
	const games: RecapGame[] = [];
	const notes = new Map<number, string>();
	if (__SPORT !== "basketball" || gids.size === 0) {
		return { games, notes };
	}
	const ctx = await createAutoRecapContext(season, undefined, false, heldBack);
	beginRecapBatch();
	try {
		for (const game of ctx.allGames) {
			if (gids.has(game.gid) && game.won && game.lost) {
				const recapGame = await ctx.buildRecapGame(game, game.day ?? 0);
				games.push(recapGame);
				notes.set(game.gid, getAutoRecap(recapGame, { wire: true }));
			}
		}
	} finally {
		endRecapBatch();
	}
	return { games, notes };
};

export const getAutoRecapsForDay = async ({
	season,
	day,
	heldBack,
}: {
	season: number;
	day: number;
	// Games still being played live on this screen (see liveGameGate.ts).
	heldBack?: readonly Game[];
}): Promise<{
	notes: Record<number, string>;
	dayRecap: string;
	// What the recaps were written from, for the Daily Schedule's league hub
	// (the night's top performers, injuries and standings): the same numbers
	// the prose uses, so the two never disagree.
	games: RecapGame[];
	standings?: RecapDayStandings;
}> => {
	// The engine reads a basketball box score - points, rebounds, assists,
	// the shooting splits, a score log kept by the basketball sim. In any
	// other sport every one of those is zero, and the recap it produced said
	// so with complete confidence. No recap beats a wrong one.
	if (__SPORT !== "basketball") {
		return { notes: {}, dayRecap: "", games: [] };
	}
	const ctx = await createAutoRecapContext(season, undefined, false, heldBack);
	const games: RecapGame[] = [];
	for (const game of ctx.allGames
		.filter((game) => (game.day ?? 0) === day && game.won && game.lost)
		.sort((a, b) => a.gid - b.gid)) {
		games.push(await ctx.buildRecapGame(game, day));
	}
	if (games.length === 0) {
		return { notes: {}, dayRecap: "", games };
	}

	// One night, one pool of phrasing. Each game seeds its own rng, so without
	// this the fourteen recaps pick independently and land on the same verbs over
	// and over - five "got past"es and four "routed"s in a single night.
	const notes: Record<number, string> = {};
	beginRecapBatch();
	try {
		for (const recapGame of games) {
			notes[recapGame.gid] = getAutoRecap(recapGame, { wire: true });
		}
	} finally {
		endRecapBatch();
	}

	const playoffs = games.some((game) => game.playoffs);
	const standings = playoffs
		? undefined
		: await nightStandings(season, day, ctx.allGames, heldBack);
	const phase = g.get("phase");
	const next = nextSlateAfter(
		day,
		ctx.allGames,
		phase === (playoffs ? PHASE.PLAYOFFS : PHASE.REGULAR_SEASON)
			? ctx.scheduleRows
			: [],
		playoffs,
	);
	if (next && playoffs) {
		next.names = {};
		for (const x of next.games) {
			for (const tid of [x.homeTid, x.awayTid]) {
				const info = await getTeamInfoBySeason(tid, season);
				if (info) {
					next.names[tid] = { region: info.region, name: info.name };
				}
			}
		}
	}
	const dayRecap = getAutoDayRecap({
		season,
		day,
		playoffs,
		games,
		standings,
		...(next ? { next } : {}),
	});

	return { notes, dayRecap, games, standings };
};

// A COLLEGE NIGHT'S RECAPS: a note under the card of each game it picks
// (the user's school's and every game with a Top 25 team - a night has a
// hundred and more, every school's), and the night told as a Top 25
// roundup of them. Read from the picked schools' own seasons, not the
// whole college season.
export const getAutoRecapsForCollegeDay = async ({
	season,
	gids,
}: {
	season: number;
	gids: number[];
}): Promise<{
	notes: Record<number, string>;
	// Each note's headline without its score (the stories' under their score
	// lines).
	heads: Record<number, string>;
	dayRecap: string;
	games: RecapGame[];
}> => {
	if (__SPORT !== "basketball" || gids.length === 0) {
		return { notes: {}, heads: {}, dayRecap: "", games: [] };
	}
	const wanted = new Set(gids);
	const seasonGames = new Map<number, Game>();
	const picked: Game[] = [];
	const read = new Set<number>();
	for (const gid of gids) {
		const game =
			(await idb.cache.games.get(gid)) ?? (await idb.league.get("games", gid));
		if (!game || !game.won || !game.lost) {
			continue;
		}
		for (const t of game.teams) {
			if (!isSchoolTid(t.tid) || read.has(t.tid)) {
				continue;
			}
			read.add(t.tid);
			for (const x of await getSchoolGames(sidOfTid(t.tid), season)) {
				seasonGames.set(x.gid, x as unknown as Game);
			}
		}
		picked.push(game);
	}
	if (picked.length === 0) {
		return { notes: {}, heads: {}, dayRecap: "", games: [] };
	}
	const ctx = await createAutoRecapContext(
		season,
		[...seasonGames.values()],
		true,
	);
	const games: RecapGame[] = [];
	for (const game of ctx.allGames
		.filter((x) => wanted.has(x.gid) && x.won && x.lost)
		.sort((a, b) => a.gid - b.gid)) {
		games.push(await ctx.buildRecapGame(game, game.day ?? 0));
	}
	const notes: Record<number, string> = {};
	const heads = new Map<number, string>();
	beginRecapBatch();
	try {
		for (const recapGame of games) {
			notes[recapGame.gid] = getAutoRecap(recapGame, { wire: true, heads });
		}
	} finally {
		endRecapBatch();
	}
	// The night together: two Wildcats on it are each their school's.
	const night = structuredClone(games);
	const byNick = new Map<string, Set<number>>();
	for (const game of night) {
		for (const t of game.teams) {
			const set = byNick.get(t.name) ?? new Set<number>();
			set.add(t.tid);
			byNick.set(t.name, set);
		}
	}
	for (const game of night) {
		for (const t of game.teams) {
			if ((byNick.get(t.name)?.size ?? 0) > 1 && t.region) {
				t.name = `${t.region} ${t.name}`;
			}
		}
	}
	const day = games[0]!.day;
	const dayRecap = withCollegeDayTags(
		getAutoDayRecap({
			season,
			day,
			playoffs: false,
			games: night,
		}),
		night,
	);
	return { notes, heads: Object.fromEntries(heads), dayRecap, games };
};

// The auto recap for a single completed game, for the box score page.
export const getAutoRecapForGid = async ({
	season,
	gid,
	games,
}: {
	season: number;
	gid: number;
	games?: Game[];
}): Promise<string | undefined> => {
	if (__SPORT !== "basketball") {
		return undefined;
	}
	const ctx = await createAutoRecapContext(
		season,
		games,
		games !== undefined && isCollegeGid(gid),
	);
	const game = ctx.allGames.find((g2) => g2.gid === gid && g2.won && g2.lost);
	if (!game) {
		return undefined;
	}
	return getAutoRecap(await ctx.buildRecapGame(game, game.day ?? 0), {
		wire: true,
	});
};

// The auto recaps of some of a season's completed games, from one context -
// a playoff series page's games, which fall on different days.
export const getAutoRecapsForGids = async ({
	season,
	gids,
}: {
	season: number;
	gids: number[];
}): Promise<Record<number, string>> => {
	if (__SPORT !== "basketball" || gids.length === 0) {
		return {};
	}
	const ctx = await createAutoRecapContext(season);
	const wanted = new Set(gids);
	const notes: Record<number, string> = {};
	beginRecapBatch();
	try {
		for (const game of ctx.allGames) {
			if (wanted.has(game.gid) && game.won && game.lost) {
				notes[game.gid] = getAutoRecap(
					await ctx.buildRecapGame(game, game.day ?? 0),
					{ wire: true },
				);
			}
		}
	} finally {
		endRecapBatch();
	}
	return notes;
};
