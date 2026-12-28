import { PHASE, PLAYER } from "../../../common/constants.ts";
import { isCollegeGid, isSchoolTid } from "../../../common/college.ts";
import type {
	MinimalPlayerRatings,
	Player,
	RatingsLog,
} from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { daysBetween } from "../../../common/calendarDates.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import {
	addLogDay,
	changesFrom,
	lastLogState,
	newRatingsLog,
} from "../../../common/ratingsLog.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { collegeSeasonShare } from "../collegeLevel/proDays.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import {
	advanceYear,
	beginYear,
	DAILY_KEYS,
	type DailyProgYear,
	YEAR_STEPS,
} from "./dailyProgs.ts";
import develop from "./develop.ts";
import ovr from "./ovr.ts";
import {
	getRealPlayerDeterminismInfo,
	realPlayerDeterminismPull,
} from "./developSeason.ts";
import updateValues from "./updateValues.ts";

// DAILY PROGS IN THE LEAGUE (the year itself: dailyProgs.ts). A player's year
// starts at preseason, where his yearly prog used to be (newPhasePreseason,
// the college level's collegePreseason), moves at the end of every sim day
// (game/play.ts countDownDay, which the college nights share), and closes on
// the last day of the regular season, so the playoffs and everything decided
// in the offseason - re-signings, the draft, retirements - see ratings with
// exactly the odds of BBGM's preseason progs. The League Setting decides how
// the next preseason progs; a year already going finishes as it started.

export const dailyProgsOn = () =>
	__SPORT === "basketball" && !!g.get("dailyProgs");

// This season's years are going on, or their logs are: daily progs on, from
// preseason to the end of the playoffs. (A Repeat Season league has no
// progs.)
export const seasonYearUnderWay = () =>
	dailyProgsOn() &&
	!g.get("repeatSeason") &&
	g.get("phase") >= PHASE.PRESEASON &&
	g.get("phase") <= PHASE.PLAYOFFS;

// THE YEAR'S CLOCK. A year runs from preseason to the last day of the
// regular season (year.ends): by then all of it is in, for a team that
// misses the playoffs as for one that makes them (Alex, 2026-12-22). A pro's
// goes by the pros' regular season, a school player's by the college one, so
// his is done before the conference tournaments.
//
// Years begun before that ran to the end of the pros' playoffs, everyone's
// on the pros' clock: the regular season was this share of them, the
// playoffs' rounds the rest. They go on as they began.
const OLD_REGULAR_SEASON_SHARE = 0.75;

// The step a year is at when the pros' regular season ends, and in the
// middle of their playoffs.
export const regularSeasonEndStep = (year: DailyProgYear) =>
	year.ends === "regularSeason"
		? YEAR_STEPS
		: YEAR_STEPS * OLD_REGULAR_SEASON_SHARE;
export const playoffsMiddleStep = (year: DailyProgYear) =>
	(regularSeasonEndStep(year) + YEAR_STEPS) / 2;

// How far through the season the league is, each a share: the pros' regular
// season by its games played, the college one by its nights, the playoffs by
// rounds (each round by its longest series so far).
type SeasonProgress = { pro: number; college: number; playoffs: number };

// Undefined outside the season (at preseason too: nothing of it is done).
const seasonProgress = async (): Promise<SeasonProgress | undefined> => {
	const phase = g.get("phase");
	const season = g.get("season");
	if (phase === PHASE.REGULAR_SEASON || phase === PHASE.AFTER_TRADE_DEADLINE) {
		let played = 0;
		for (const game of await idb.cache.games.getAll()) {
			if (
				game.season === season &&
				!game.playoffs &&
				!isCollegeGid(game.gid) &&
				game.teams[0].tid >= 0 &&
				game.teams[1].tid >= 0
			) {
				played += 1;
			}
		}
		let left = 0;
		for (const game of await idb.cache.schedule.getAll()) {
			// (Not the All-Star Game, the trade deadline or a day off.)
			if (game.homeTid >= 0 && game.awayTid >= 0) {
				left += 1;
			}
		}
		if (played + left === 0) {
			return;
		}
		const pro = played / (played + left);
		return {
			pro,
			college: g.get("collegeLevel") ? await collegeSeasonShare(pro) : pro,
			playoffs: 0,
		};
	}
	if (phase === PHASE.PLAYOFFS) {
		const numGames = g.get("numGamesPlayoffSeries", "current");
		const playoffSeries = await idb.cache.playoffSeries.get(season);
		let playoffs = 0;
		if (
			playoffSeries &&
			numGames.length > 0 &&
			playoffSeries.currentRound >= 0
		) {
			const round = playoffSeries.currentRound;
			let longest = 0;
			for (const series of playoffSeries.series[round] ?? []) {
				if (series.away) {
					longest = Math.max(longest, series.home.won + series.away.won);
				}
			}
			playoffs =
				(round + Math.min(1, longest / (numGames[round] ?? 1))) /
				numGames.length;
		}
		return { pro: 1, college: 1, playoffs };
	}
};

// The step a year is at today. YEAR_STEPS, its end, only once its regular
// season is over (one that runs through the playoffs: closeDailyProgs).
const stepAt = (
	progress: SeasonProgress,
	ends: DailyProgYear["ends"],
	tid: number,
) => {
	let done: number;
	if (ends === "regularSeason") {
		done = isSchoolTid(tid) ? progress.college : progress.pro;
		if (done >= 1) {
			return YEAR_STEPS;
		}
	} else {
		done =
			OLD_REGULAR_SEASON_SHARE * progress.pro +
			(1 - OLD_REGULAR_SEASON_SHARE) * progress.playoffs;
	}
	return Math.min(YEAR_STEPS - 1, Math.round(YEAR_STEPS * done));
};

// THE SEASON'S RATINGS DAY BY DAY (common/ratingsLog.ts): every player's
// log of this season's row, written at the end of each sim day with what
// moved on it that day - his progs, an injury's loss, an edit since - so the
// player page can open the season into months, weeks and days.

// Where this season's days are: opening night on the NBA calendar (days
// count from it), else the regular season's length in league days (day 1 is
// opening night); the next day to be played and the last one counted.
export type SeasonDays = {
	start?: string;
	regular?: number;
	next?: number;
	counted?: number;
	round?: number;
};

export const seasonDays = async (): Promise<SeasonDays> => {
	const season = g.get("season");
	const phase = g.get("phase");
	let regular = 0;
	let opening: string | undefined;
	let nextDay: number | undefined;
	let nextDate: string | undefined;
	const seeDate = (date: string | undefined) => {
		if (date !== undefined && (opening === undefined || date < opening)) {
			opening = date;
		}
	};
	for (const game of await idb.cache.games.getAll()) {
		if (game.season !== season || isCollegeGid(game.gid)) {
			continue;
		}
		if (!game.playoffs && game.day !== undefined && game.day > regular) {
			regular = game.day;
		}
		seeDate(game.date);
	}
	for (const game of await idb.cache.schedule.getAll()) {
		if (isOffDay(game.homeTid, game.awayTid)) {
			continue;
		}
		if (phase !== PHASE.PLAYOFFS && game.day > regular) {
			regular = game.day;
		}
		seeDate(game.date);
		if (nextDay === undefined || game.day < nextDay) {
			nextDay = game.day;
			nextDate = game.date;
		}
	}
	const counted = g.get("lastDailyCountdownDay");
	const countedThisSeason =
		counted?.season === season && counted.phase >= PHASE.REGULAR_SEASON
			? counted
			: undefined;
	const out: SeasonDays = {};
	if (opening !== undefined) {
		out.start = opening;
		if (nextDate !== undefined) {
			out.next = daysBetween(opening, nextDate);
		}
		if (countedThisSeason?.date !== undefined) {
			out.counted = daysBetween(opening, countedThisSeason.date);
		}
	} else {
		if (regular > 0) {
			out.regular = regular;
		}
		if (nextDay !== undefined) {
			out.next = nextDay - 1;
		}
		if (countedThisSeason) {
			out.counted = countedThisSeason.day - 1;
		}
		if (phase === PHASE.PLAYOFFS) {
			const round = (await idb.cache.playoffSeries.get(season))?.currentRound;
			const numRounds = g.get("numGamesPlayoffSeries", "current").length;
			// (-1: the play-in tournament.)
			if (round !== undefined && numRounds > 0) {
				out.round = Math.max(-1, Math.min(round, numRounds - 1));
			}
		}
	}
	return out;
};

// The day a sim day's end is, from where the season's days are.
const dayOfNight = (
	days: SeasonDays,
	night: { day: number | undefined; date: string | undefined },
) => {
	if (days.start !== undefined) {
		return night.date === undefined
			? undefined
			: daysBetween(days.start, night.date);
	}
	return night.day === undefined ? undefined : night.day - 1;
};

// (A log's last ratings, kept beside it so a day doesn't read the whole log
// again: read again only when the log isn't what it was.)
const keptStates = new WeakMap<
	RatingsLog,
	{ open: string; days: string; state: number[] }
>();
const lastStateOf = (log: RatingsLog) => {
	const kept = keptStates.get(log);
	if (kept && kept.days === log.days && kept.open === log.open) {
		return kept.state;
	}
	const state = lastLogState(log);
	keptStates.set(log, { open: log.open, days: log.days, state });
	return state;
};

// What changed on his row since its log last saw it, as day `day`'s. Returns
// whether anything did.
const logChanges = (
	log: RatingsLog,
	ratings: MinimalPlayerRatings,
	day: number,
	days: SeasonDays,
) => {
	const state = lastStateOf(log);
	const changes = changesFrom(state, ratings as any);
	if (changes.length === 0) {
		return false;
	}
	addLogDay(log, day, changes, days.round);
	for (const [i, value] of changes) {
		state[i] = value;
	}
	keptStates.set(log, { open: log.open, days: log.days, state });
	placeLog(log, days);
	return true;
};

// Where the log's days are on the season's (ratingsLog.ts historyPeriods).
const placeLog = (log: RatingsLog, days: SeasonDays) => {
	if (days.start !== undefined) {
		log.start ??= days.start;
	} else if (days.regular !== undefined) {
		log.regular = days.regular;
	}
};

// How many ratings rows his season has (his last ones): more than one where
// a long injury cost him athleticism (game/writePlayerStats.ts).
const seasonRowCount = (
	rows: readonly { season: number }[],
	season: number,
) => {
	let count = 0;
	for (let i = rows.length - 1; i >= 0 && rows[i]!.season === season; i--) {
		count += 1;
	}
	return count;
};

// The season's later rows on its log (types.ts RatingsLog rows), each where
// it began: one it doesn't have yet began on `day`. Returns whether the log
// changed.
const logRows = (log: RatingsLog, count: number, day: number) => {
	const rows = log.rows ?? [];
	if (rows.length === count - 1) {
		return false;
	}
	const next = rows.slice(0, Math.max(0, count - 1));
	while (next.length < count - 1) {
		next.push(day);
	}
	if (next.length === 0) {
		delete log.rows;
	} else {
		log.rows = next;
	}
	return true;
};

// A new log for his row as it is now: from opening night, or from day
// `since` with the season under way. (Rows the season already has began
// before it.)
const startLog = (
	p: {
		ratings: readonly { season: number }[];
		ratingsLog?: Player["ratingsLog"];
	},
	ratings: MinimalPlayerRatings,
	days: SeasonDays,
	since: number | undefined,
) => {
	const log = newRatingsLog(ratings as any, since);
	placeLog(log, days);
	logRows(log, seasonRowCount(p.ratings, ratings.season), (since ?? 0) - 1);
	p.ratingsLog ??= {};
	p.ratingsLog[ratings.season] = log;
	return log;
};

// An edit to his row between sim days (Change Progs): before opening
// night's games, the log starts again from it; after, it's the next day's
// change; once the season is over, the log goes. Returns whether the log
// changed.
export const logRatingsEdit = async (p: Player) => {
	const ratings = last(p.ratings);
	const log = p.ratingsLog?.[ratings.season];
	if (!log || ratings.season !== g.get("season")) {
		return false;
	}
	if (log.end !== undefined) {
		// (The season's progs redone after its year: the log isn't this row's
		// any more.)
		delete p.ratingsLog![ratings.season];
		return true;
	}
	const days = await seasonDays();
	if (days.counted === undefined) {
		startLog(p, ratings, days, log.since);
		return true;
	}
	return logChanges(log, ratings, days.next ?? days.counted, days);
};

type DevelopingPlayer = Parameters<typeof develop>[0] & {
	dailyProgs?: DailyProgYear;
	ratingsLog?: Player["ratingsLog"];
};

// At preseason, in place of develop(p, 1): his year starts from this season's
// row (added by addRatingsRow, still last season's ratings) and its
// preseason share goes on it. `pulls`: the college level's own, after Real
// Player Determinism's. `rowAtStep`: the row is already where his year is at
// this step (openArrivedYears). `log`: the season's ratings log begins on
// the row as the year leaves it - from opening night, or from day `since`
// with the season under way - unless "keep" (Change Progs: the season so far
// stays as it was seen, logRatingsEdit).
export const startDailyYear = async (
	p: DevelopingPlayer,
	coachingLevel: number = DEFAULT_LEVEL,
	pulls: DailyProgYear["pulls"] = [],
	rowAtStep?: number,
	log: { days: SeasonDays; since?: number } | "keep" = { days: {} },
) => {
	const ratings = last(p.ratings) as MinimalPlayerRatings & Record<string, any>;
	delete p.dailyProgs;
	if (log !== "keep") {
		delete p.ratingsLog?.[ratings.season];
	}
	if (ratings.locked) {
		// Locked ratings skip progs, as they always have (develop flags them).
		await develop(p, 1, false, coachingLevel);
		return;
	}
	const age = ratings.season - p.born.year;
	const rpd = realPlayerDeterminismPull(
		await getRealPlayerDeterminismInfo(p.srID, false),
		age,
	);
	p.dailyProgs = beginYear({
		ratings,
		season: ratings.season,
		age,
		coachingLevel,
		pulls: [
			...(rpd
				? [
						{
							weight: rpd.weight,
							to: DAILY_KEYS.map((key) => rpd.to[key] ?? null),
						},
					]
				: []),
			...pulls,
		],
		rowAtStep,
	});
	// ovr, pot (this year finished first), pos, skills.
	await develop(p, 0);
	ratings.opening = { ovr: ratings.ovr, pot: ratings.pot };
	if (log !== "keep") {
		startLog(p, ratings, log.days, log.since);
	}
};

// A year rolled again from this season's row as it is now (Change Progs:
// last season's ratings), taken to where `year` was with fresh dice, on the
// same clock.
export const restartDailyYear = async (
	p: DevelopingPlayer,
	year: DailyProgYear,
) => {
	await startDailyYear(p, year.coachingLevel, [], undefined, "keep");
	if (!p.dailyProgs) {
		return;
	}
	if (year.ends === undefined) {
		delete p.dailyProgs.ends;
	}
	if (year.step > 0) {
		advanceYear(p.dailyProgs, last(p.ratings), year.step);
		await develop(p, 0);
	}
};

// This season's log still being written: till the end of the playoffs, past
// the end of his year (an injury's loss, an edit).
const openLog = (p: Player) => {
	const season = g.get("season");
	const log = p.ratingsLog?.[season];
	return log && log.end === undefined && last(p.ratings).season === season
		? log
		: undefined;
};

// Everyone whose year or log is going on: pros, free agents and the college
// level's players at schools (see SCHOOL PLAYERS in db/Cache.ts).
const playersInYears = async () =>
	(await idb.cache.players.getAllWithSchools()).filter(
		(p) => p.dailyProgs !== undefined || openLog(p) !== undefined,
	);

// His year's end: exactly the formula, and pot now as at any year's end.
const endYear = async (p: DevelopingPlayer) => {
	const year = p.dailyProgs!;
	delete p.dailyProgs;
	advanceYear(year, last(p.ratings), YEAR_STEPS);
	await develop(p, 0);
};

// Everyone's values once years have ended. (A pro's ovr is part of what
// values are set against.)
const updateValuesAfterEnds = async (ended: Player[]) => {
	if (ended.some((p) => !isSchoolTid(p.tid))) {
		local.playerOvrMeanStdStale = true;
	}
	for (const p of ended) {
		await updateValues(p);
	}
};

// Every year on to where the season is, and what moved on each row in its
// season's log, as day `today`'s. A year whose season is over ends there.
// Players whose shown ratings moved get their ovr, pot, position, skills and
// value redone.
const advanceYears = async (
	progress: SeasonProgress,
	days: SeasonDays | undefined,
	today: number | undefined,
) => {
	const moved: Player[] = [];
	const ended: Player[] = [];
	for (const p of await playersInYears()) {
		const year = p.dailyProgs;
		const ratings = last(p.ratings);
		// (A year that can't go on: his ratings row isn't its season's any
		// more.)
		if (year && ratings.season !== year.season) {
			delete p.dailyProgs;
			await idb.cache.players.put(p);
			continue;
		}
		if (ratings.locked) {
			continue;
		}
		let write = false;
		let log = openLog(p);
		// (A year from before logs were kept: its log begins today.)
		if (year && !p.ratingsLog?.[year.season] && days && today !== undefined) {
			log = startLog(p, ratings, days, today);
			write = true;
		}
		if (year) {
			const step = stepAt(progress, year.ends, p.tid);
			if (step >= YEAR_STEPS) {
				await endYear(p);
				ended.push(p);
				write = true;
			} else if (year.step < step && advanceYear(year, ratings, step)) {
				// Pot (the costly part) is the ovr he's heading for: redone when
				// ovr moves, and when the year ends.
				const ovrMoved = ovr(ratings) !== ratings.ovr;
				await develop(p, 0, false, undefined, !ovrMoved);
				moved.push(p);
				write = true;
			}
		}
		if (log && days && today !== undefined) {
			write = logChanges(log, ratings, today, days) || write;
			// (A row added tonight - an injury's - began today: the row before
			// it is through yesterday.)
			write =
				logRows(log, seasonRowCount(p.ratings, ratings.season), today) || write;
		}
		if (write) {
			await idb.cache.players.put(p);
		}
		// (A day that moved nothing on the row isn't written: the year goes on
		// in the cache's copy of him, and its dice are saved with his next
		// write - a game, a tick, the year's end. Read back from before that
		// (a reload, a league mate taking over the sim), the days since are
		// rolled again from where it was saved, with the same odds.)
	}
	for (const p of moved) {
		await updateValues(p);
	}
	await updateValuesAfterEnds(ended);
};

// The end of a sim day (`night`: its day on the schedule, its date on the
// NBA calendar).
export const dailyProgsDay = async (night?: {
	day: number | undefined;
	date: string | undefined;
}) => {
	const progress = await seasonProgress();
	if (!progress) {
		return;
	}
	const days = night ? await seasonDays() : undefined;
	const today = days && night ? dayOfNight(days, night) : undefined;
	await advanceYears(progress, days, today);
};

// The playoffs are starting: the years that end with the regular season are
// over, however it ended. (Its last day has ended them; this is for a
// season cut short, one moved on to the playoffs with games left.)
export const endRegularSeasonYears = async () => {
	const days = await seasonDays();
	await advanceYears({ pro: 1, college: 1, playoffs: 0 }, days, days.counted);
};

// PLAYERS WHO ARRIVE WITH THE YEAR UNDER WAY: a new league's real players, a
// league file's, the schools' players when the college level arrives. They
// come with this season's ratings, and those are taken as where his year is
// today, its share so far already in them - at preseason, the preseason share
// (Alex, 2026-12-18): his year opens on them, nothing on them moves, and the
// rest of it (from preseason, 3/4 of the average change and the luck still to
// come) goes on through the regular season (dailyProgs.ts beginYear
// rowAtStep). Once that is over all of it is in them, and no year opens. (Real
// Player Determinism pulls real players in, as in any season.) A new
// league's made-up players don't need it: they're made through last season
// and open their year as at any preseason, the preseason share put on them
// then, and go on to today's step (league/create/createRandomPlayers.ts).
// Before 2026-12-18 nobody had a year in his first season, and nothing moved
// till the next preseason.
export const openArrivedYears = async (players: Player[]) => {
	if (!seasonYearUnderWay()) {
		return;
	}
	const season = g.get("season");
	const progress = await seasonProgress();
	// (Their logs begin today: the next day to be played, after any already
	// counted.)
	const days = await seasonDays();
	const since =
		days.counted === undefined && (days.next ?? 0) <= 0
			? undefined
			: (days.next ?? (days.counted ?? -1) + 1);
	const opened: Player[] = [];
	for (const p of players) {
		const ratings = last(p.ratings);
		if (
			p.dailyProgs?.season === season ||
			ratings.season !== season ||
			ratings.locked ||
			!progsThisSeason(p, season)
		) {
			continue;
		}
		const step = progress ? stepAt(progress, "regularSeason", p.tid) : 0;
		if (step >= YEAR_STEPS) {
			continue;
		}
		await startDailyYear(p, DEFAULT_LEVEL, [], step, { days, since });
		opened.push(p);
		await idb.cache.players.put(p);
	}
	if (opened.length > 0) {
		local.playerOvrMeanStdStale = true;
		for (const p of opened) {
			await updateValues(p);
		}
	}
	// Everyone else on to today's step (a new league's made-up players, when
	// it begins after opening night).
	await dailyProgsDay();
};

// Whether this season's progs are his: a pro's or a free agent's, or a school
// player's past his first college season (a freshman's first has none,
// collegeLevel/season.ts collegePreseason).
const progsThisSeason = (p: Player, season: number) => {
	if (isSchoolTid(p.tid)) {
		const school = p.school;
		return (
			!!school &&
			school.year0 <= season &&
			(school.year0 < season || school.from !== undefined)
		);
	}
	return p.tid >= PLAYER.FREE_AGENT;
};

// The end of the playoffs: any year still going (one begun before years
// ended with the regular season) ends, and every log of the season does, on
// its last day.
export const closeDailyProgs = async () => {
	const ended: Player[] = [];
	const days = await seasonDays();
	for (const p of await playersInYears()) {
		const ratings = last(p.ratings);
		if (p.dailyProgs) {
			if (ratings.season === p.dailyProgs.season && !ratings.locked) {
				await endYear(p);
				ended.push(p);
			} else {
				delete p.dailyProgs;
			}
		}
		const log = openLog(p);
		if (log && !ratings.locked && days.counted !== undefined) {
			logChanges(log, ratings, days.counted, days);
			placeLog(log, days);
			log.end = days.counted;
		}
		await idb.cache.players.put(p);
	}
	await updateValuesAfterEnds(ended);
};

// A year still open on this player from a season gone by (a sim stopped
// between the playoffs and the draft lottery on an older build, a setting
// flipped mid-year): closed on its own row before the new season's is added.
export const closeLeftoverYear = async (p: DevelopingPlayer) => {
	const year = p.dailyProgs;
	if (!year) {
		return;
	}
	const ratings = last(p.ratings);
	if (ratings.season === year.season && !ratings.locked) {
		await endYear(p);
	} else {
		delete p.dailyProgs;
	}
};
