import { PHASE, PLAYER } from "../../../common/constants.ts";
import { isCollegeGid, isSchoolTid } from "../../../common/college.ts";
import type { MinimalPlayerRatings, Player } from "../../../common/types.ts";
import { last } from "../../../common/utils.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { idb } from "../../db/index.ts";
import { g, local } from "../../util/index.ts";
import {
	advanceYear,
	beginYear,
	DAILY_KEYS,
	type DailyProgYear,
	startForYearEnd,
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

type DevelopingPlayer = Parameters<typeof develop>[0] & {
	dailyProgs?: DailyProgYear;
};

// At preseason, in place of develop(p, 1): his year starts from this season's
// row (added by addRatingsRow, still last season's ratings) and its
// preseason share goes on it. `pulls`: the college level's own, after Real
// Player Determinism's. `from`: where it starts from, for a row that already
// has this season's ratings (openArrivedYears).
export const startDailyYear = async (
	p: DevelopingPlayer,
	coachingLevel: number = DEFAULT_LEVEL,
	pulls: DailyProgYear["pulls"] = [],
	from?: number[],
) => {
	const ratings = last(p.ratings) as MinimalPlayerRatings & Record<string, any>;
	delete p.dailyProgs;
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
		from,
	});
	// ovr, pot (this year finished first), pos, skills.
	await develop(p, 0);
	ratings.opening = { ovr: ratings.ovr, pot: ratings.pot };
};

// A year rolled again from this season's row as it is now (Change Progs:
// last season's ratings), taken to `step` with fresh dice.
export const restartDailyYear = async (
	p: DevelopingPlayer,
	step: number,
	coachingLevel: number,
) => {
	await startDailyYear(p, coachingLevel);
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

// The end of a sim day: every year on to today's step. Players whose shown
// ratings moved get their ovr, pot, position, skills and value redone.
export const dailyProgsDay = async () => {
	const step = await stepToday();
	if (step === undefined) {
		return;
	}
	const moved: Player[] = [];
	for (const p of await playersInYears()) {
		const year = p.dailyProgs!;
		if (lost(p)) {
			delete p.dailyProgs;
			await idb.cache.players.put(p);
			continue;
		}
		const ratings = last(p.ratings);
		if (ratings.locked || year.step >= step) {
			continue;
		}
		if (advanceYear(year, ratings, step)) {
			// Pot (the costly part) is the ovr he's heading for: redone when
			// ovr moves, and when the year closes.
			const ovrMoved = ovr(ratings) !== ratings.ovr;
			await develop(p, 0, false, undefined, !ovrMoved);
			moved.push(p);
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
// come with this season's ratings, as BBGM gives them: the season's progs
// all done at once. So a year opens for each as it would have at preseason,
// from where it has to start to end, on average, on the ratings he came with
// (dailyProgs.ts startForYearEnd), and goes on to today's step: young players
// open below them and climb, vets open above and fade, and the year ends with
// a year's own luck around them, as any season's (Real Player Determinism
// pulls real players in, as in any season). A new league's made-up players
// don't need it: they're made through last season and open their year as
// at any preseason (league/create/createRandomPlayers.ts), so nothing about
// their year is guessed. Before 2026-12-18 nobody had a year in his first
// season, and nothing moved till the next preseason.
export const openArrivedYears = async (players: Player[]) => {
	if (!seasonYearUnderWay()) {
		return;
	}
	const season = g.get("season");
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
		await startDailyYear(
			p,
			DEFAULT_LEVEL,
			[],
			startForYearEnd(ratings, season - p.born.year, DEFAULT_LEVEL),
		);
		opened.push(p);
		await idb.cache.players.put(p);
	}
	if (opened.length > 0) {
		local.playerOvrMeanStdStale = true;
		for (const p of opened) {
			await updateValues(p);
		}
	}
	// Everyone on to today's step (a league begun in the playoffs, a college
	// level turned on mid-season).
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

// The end of the playoffs: every year closes on its formula, exactly.
export const closeDailyProgs = async () => {
	const closed: Player[] = [];
	for (const p of await playersInYears()) {
		const year = p.dailyProgs!;
		delete p.dailyProgs;
		const ratings = last(p.ratings);
		if (ratings.season === year.season && !ratings.locked) {
			advanceYear(year, ratings, YEAR_STEPS);
			// (pot now as at any year's end)
			await develop(p, 0);
			closed.push(p);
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
