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
// (game/play.ts countDownDay, which the college nights share), and closes when
// the playoffs end (newPhaseBeforeDraft), so everything decided in the
// offseason - re-signings, the draft, retirements - sees ratings with exactly
// the odds of BBGM's preseason progs. The League Setting decides how the next
// preseason progs; a year already going finishes as it started.

export const dailyProgsOn = () =>
	__SPORT === "basketball" && !!g.get("dailyProgs");

// This season's years are going on: daily progs on, from preseason to the end
// of the playoffs. (A Repeat Season league has no progs.)
export const seasonYearUnderWay = () =>
	dailyProgsOn() &&
	!g.get("repeatSeason") &&
	g.get("phase") >= PHASE.PRESEASON &&
	g.get("phase") <= PHASE.PLAYOFFS;

// The regular season's share of the year (the NBA's: about 170 of the 230
// days from opening night to the end of the Finals).
const REGULAR_SEASON_SHARE = 0.75;
// The step the regular season ends at (stepToday's clock), and the playoffs'
// own middle.
export const REGULAR_SEASON_END_STEP = YEAR_STEPS * REGULAR_SEASON_SHARE;
export const PLAYOFFS_MIDDLE_STEP = (REGULAR_SEASON_END_STEP + YEAR_STEPS) / 2;

// How far through the year the league is: the regular season by its games
// played, the playoffs by rounds (each round by its longest series so far).
// Undefined outside the season. Never the last step: that is the end of the
// playoffs (closeDailyProgs).
export const stepToday = async (): Promise<number | undefined> => {
	const phase = g.get("phase");
	const season = g.get("season");
	let done: number;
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
		done = (REGULAR_SEASON_SHARE * played) / (played + left);
	} else if (phase === PHASE.PLAYOFFS) {
		const numGames = g.get("numGamesPlayoffSeries", "current");
		const playoffSeries = await idb.cache.playoffSeries.get(season);
		let rounds = 0;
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
			rounds =
				(round + Math.min(1, longest / (numGames[round] ?? 1))) /
				numGames.length;
		}
		done = REGULAR_SEASON_SHARE + (1 - REGULAR_SEASON_SHARE) * rounds;
	} else {
		return;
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
// last season's ratings), taken to `step` with fresh dice.
export const restartDailyYear = async (
	p: DevelopingPlayer,
	step: number,
	coachingLevel: number,
) => {
	await startDailyYear(p, coachingLevel, [], undefined, "keep");
	if (p.dailyProgs && step > 0) {
		advanceYear(p.dailyProgs, last(p.ratings), step);
		await develop(p, 0);
	}
};

// Everyone whose year is going on: pros, free agents and the college
// level's players at schools (see SCHOOL PLAYERS in db/Cache.ts).
const playersInYears = async () =>
	(await idb.cache.players.getAllWithSchools()).filter(
		(p) => p.dailyProgs !== undefined,
	);

// A year that can't go on: his ratings row isn't its season's any more.
const lost = (p: Player) => last(p.ratings).season !== p.dailyProgs!.season;

// The end of a sim day (`night`: its day on the schedule, its date on the
// NBA calendar): every year on to today's step, and what moved on each row
// today in its season's log. Players whose shown ratings moved get their
// ovr, pot, position, skills and value redone.
export const dailyProgsDay = async (night?: {
	day: number | undefined;
	date: string | undefined;
}) => {
	const step = await stepToday();
	if (step === undefined) {
		return;
	}
	const days = night ? await seasonDays() : undefined;
	const today = days && night ? dayOfNight(days, night) : undefined;
	const moved: Player[] = [];
	for (const p of await playersInYears()) {
		const year = p.dailyProgs!;
		if (lost(p)) {
			delete p.dailyProgs;
			await idb.cache.players.put(p);
			continue;
		}
		const ratings = last(p.ratings);
		if (ratings.locked) {
			continue;
		}
		let write = false;
		// (A year from before logs were kept: its log begins today.)
		let log = p.ratingsLog?.[year.season];
		if (!log && days && today !== undefined) {
			log = startLog(p, ratings, days, today);
			write = true;
		}
		if (year.step < step && advanceYear(year, ratings, step)) {
			// Pot (the costly part) is the ovr he's heading for: redone when
			// ovr moves, and when the year closes.
			const ovrMoved = ovr(ratings) !== ratings.ovr;
			await develop(p, 0, false, undefined, !ovrMoved);
			moved.push(p);
			write = true;
		}
		if (log && days && today !== undefined && log.end === undefined) {
			write = logChanges(log, ratings, today, days) || write;
			// (A row added tonight - an injury's - began today: the row before
			// it is through yesterday.)
			write =
				logRows(log, seasonRowCount(p.ratings, year.season), today) || write;
		}
		if (write) {
			await idb.cache.players.put(p);
		}
		// (A day that moved nothing on the row isn't written: the year goes on
		// in the cache's copy of him, and its dice are saved with his next
		// write - a game, a tick, the year's close. Read back from before that
		// (a reload, a league mate taking over the sim), the days since are
		// rolled again from where it was saved, with the same odds.)
	}
	for (const p of moved) {
		await updateValues(p);
	}
};

// PLAYERS WHO ARRIVE WITH THE YEAR UNDER WAY: a new league's real players, a
// league file's, the schools' players when the college level arrives. They
// come with this season's ratings, and those are taken as where his year is
// today, its share so far already in them - at preseason, the preseason share
// (Alex, 2026-12-18): his year opens on them, nothing on them moves, and the
// rest of it (from preseason, 3/4 of the average change and the luck still to
// come) goes on through the Finals (dailyProgs.ts beginYear rowAtStep). (Real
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
	const step = (await stepToday()) ?? 0;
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

// The end of the playoffs: every year closes on its formula, exactly, on the
// last day of the season (its log ends there).
export const closeDailyProgs = async () => {
	const closed: Player[] = [];
	const days = await seasonDays();
	for (const p of await playersInYears()) {
		const year = p.dailyProgs!;
		delete p.dailyProgs;
		const ratings = last(p.ratings);
		if (ratings.season === year.season && !ratings.locked) {
			advanceYear(year, ratings, YEAR_STEPS);
			// (pot now as at any year's end)
			await develop(p, 0);
			closed.push(p);
			const log = p.ratingsLog?.[year.season];
			if (log && log.end === undefined && days.counted !== undefined) {
				logChanges(log, ratings, days.counted, days);
				placeLog(log, days);
				log.end = days.counted;
			}
		}
		await idb.cache.players.put(p);
	}
	if (closed.length > 0) {
		local.playerOvrMeanStdStale = true;
		for (const p of closed) {
			await updateValues(p);
		}
	}
};

// A year still open on this player from a season gone by (a sim stopped
// between the playoffs and the draft lottery on an older build, a setting
// flipped mid-year): closed on its own row before the new season's is added.
export const closeLeftoverYear = async (p: DevelopingPlayer) => {
	const year = p.dailyProgs;
	if (!year) {
		return;
	}
	delete p.dailyProgs;
	const ratings = last(p.ratings);
	if (ratings.season === year.season && !ratings.locked) {
		advanceYear(year, ratings, YEAR_STEPS);
		await develop(p, 0);
	}
};
