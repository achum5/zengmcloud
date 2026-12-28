import {
	closeLeftoverYear,
	dailyProgsOn,
	openArrivedYears,
	startDailyYear,
} from "../player/dailyProgsLeague.ts";
import { settleFace } from "../../util/face.ts";
import { DAILY_KEYS } from "../player/dailyProgs.ts";
import { repriceNil } from "./nilReprice.ts";
import { bracketologyTick, preseasonBracketology } from "./bracketology.ts";
import { doCollegeAwards } from "./awards.ts";
import { saveFinalEfficiency, savePreseasonEfficiency } from "./efficiency.ts";
import { collegeLevelPlayers, placeCollegePlayers } from "./players.ts";
import { hideRealProspects } from "./realRecruits.ts";
import {
	COLLEGE_SEASONS,
	collegeDayDate,
	scoutedFuzz,
	sidOfTid,
} from "../../../common/college.ts";
import { logDraftMove } from "./declare.ts";
import { logReSigned, logWalkOn } from "./events.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import type {
	CollegeScheduleGame,
	SchoolSeason,
} from "../../../common/collegeTypes.ts";
import { newSchoolSeason } from "./seasonRows.ts";
import { getSchoolSeasons, schoolSeasonsNow } from "./read.ts";
import type {
	Conditions,
	Player,
	PlayerWithoutKey,
} from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { pruneOldGames } from "../phase/pruneOldGames.ts";
import { g } from "../../util/index.ts";
import { duringNight } from "../../util/eventDate.ts";
import { orphanedScheduleGids } from "../game/orphanedSchedule.ts";
import { syncDebugLog } from "../sync/debugLog.ts";
import { league, player, season as seasonCore } from "../index.ts";
import {
	calibrateClass,
	classAmongReal,
	classPros,
	classSizeFor,
	convertMadeUpClasses,
	enableCollegeLevel,
	enrollProspect,
	genFreshman,
	markClassesFitFrom,
	placeClass,
	placeRealProspects,
	realFilledDraftYears,
	ROSTER_SIZE,
	seedStartingNil,
} from "./setup.ts";
import { giveHomeStates } from "./homeStates.ts";
import { starsForRank } from "../college/util.ts";
import { REGULAR_SEASON_LAST_DAY } from "./schedule.ts";
import { finalPoll, pollTick, preseasonPoll } from "./polls.ts";
import { simCollegeGames } from "./sim.ts";
import { collegeReelPicks } from "./recapReels.ts";
import { forgetAhead, sendAhead } from "./helper.ts";
import { planSchoolPlayThrough } from "../smartCpu/collegePlayThrough.ts";
import { noteCollege } from "./speedLog.ts";
import { agePlayerFace } from "../player/agePlayerFace.ts";
import { updatePrestige } from "./prestige.ts";
import { realignConferences } from "./realign.ts";
import { gradeSeasons, nilBudgetOf } from "./athleticDirector.ts";
import { carriedMood, evaluateCoach, fillOpenings } from "./carousel.ts";
import {
	lastThreeRowsAll,
	refreshSchoolBudgets,
	schoolLevelLastThree,
} from "./budget.ts";
import {
	advancePostseason,
	makeEvents,
	startCollegeTournaments,
} from "./postseason.ts";
import {
	recruitingTick,
	signingDay,
	startRecruitingClass,
} from "./recruiting.ts";
import {
	collegeFeedsDraft,
	collegeReplacesReal,
	enterDraft,
	keepsRealDraftYear,
	realDraftYear,
	splitLeavers,
} from "./draftClass.ts";
import { openStayOrLeave, resolveStayOrLeave } from "./stay.ts";
import { refreshSchoolBar } from "./topBar.ts";
import { inductCollegeHof } from "./hallOfFame.ts";
import { checkSchoolJerseyRetirement } from "./retiredJerseys.ts";
import { keepSchoolSeasonEnd } from "./schoolSeasonEnd.ts";
import { advStats } from "../../util/advStats.ts";
import {
	closePortal,
	leaveCollege,
	openPortal,
	portalOpen,
	portalTick,
} from "./portal.ts";
import { keepRealTarget, realProgsPull, steerRealProgs } from "./realProgs.ts";
import {
	collegeClock,
	collegeDaysShownAs,
	makeCollegeDayMap,
	proDaysBefore,
	collegeNightsDated,
	saveCollegeDayMap,
	collegeDayMap,
	proDaysPlayed,
} from "./proDays.ts";
import {
	countDownCollegeInjuries,
	refreshCollegeInjuryDays,
} from "./injuryDays.ts";
import {
	calendarClock,
	DEFAULT_REGULAR_SEASON_RATE,
	ticksBetween,
} from "../game/calendarTicks.ts";
import { collegeCalendar } from "./calendar.ts";
import { daysBetween } from "../../../common/calendarDates.ts";
import { storedClassicDays } from "../game/classicDays.ts";
import { currentDayCount } from "../game/refreshCalendarDays.ts";
import {
	historyClosedClass,
	inCollegeHistory,
} from "../../util/collegeHistoryMode.ts";

// The college season, driven by the pro one: schools' rows and the schedule
// when the pro regular season starts, the college nights that go with each
// pro day as it's played (one clock, proDays.ts), whatever's left when the
// pro playoffs start, and the offseason (players leave, the rest develop,
// freshmen arrive) with the pro one.

export const collegeLevelOn = () =>
	g.get("collegeLevel") && __SPORT === "basketball";

// The pro phases the college season is played in (playCollegeDay).
const COLLEGE_PHASES = new Set<number>([
	PHASE.REGULAR_SEASON,
	PHASE.AFTER_TRADE_DEADLINE,
]);

// Old box scores and replays, as the pros' (phase/pruneOldGames.ts): Save
// Old Box Scores' and Auto-Save Replays' college boxes.
const pruneBoxScores = async () => {
	// (College History's season keeps none: history.ts.)
	if (inCollegeHistory()) {
		return;
	}
	await pruneOldGames("college");
};

// Each roster's NIL this season (thousands), for the Finances page's
// charts.
const nilPayrolls = async (season: number) => {
	const payrolls = new Map<number, number>();
	for (const p of await collegeLevelPlayers()) {
		if (p.school && p.school.exit === undefined && p.school.year0 <= season) {
			const sid = p.school.sid;
			payrolls.set(sid, (payrolls.get(sid) ?? 0) + (p.school.nil ?? 0));
		}
	}
	return payrolls;
};

// Every school's row for this season, made at the preseason as BBGM makes
// each team's (newPhasePreseason), so the school's pages have the season
// from its start, and made again as the regular season starts, with its NIL
// payroll then and any change to the school since. A season under way keeps
// its row. (Before 2026-12-07 the rows came with the regular season only, so
// in a preseason League History threw and Coach History had nothing.)
export const putSchoolSeasonRows = async () => {
	const season = g.get("season");
	const payrolls = await nilPayrolls(season);
	const coached = new Set(g.get("collegeUserSids") ?? []);
	// Every school's rows read before any is written: a new row moves the
	// cache's index of the schools' rows, and a read after it rebuilt the
	// whole index (all the schools' rows of three seasons) for each school.
	const bySid = (rows: SchoolSeason[]) =>
		new Map(rows.map((row) => [sidOfTid(row.tid), row]));
	const nowRows = bySid(await schoolSeasonsNow(season));
	const prevRows = bySid(await getSchoolSeasons(season - 1));
	for (const s of await idb.cache.schools.getAll()) {
		const now = nowRows.get(s.sid);
		if (now && now.won + now.lost > 0) {
			continue;
		}
		// The pro maker's row (seasonRows.ts). Cash carries over, as a pro
		// team's.
		const prev = prevRows.get(s.sid);
		await idb.cache.teamSeasons.put({
			...(now ? { rid: now.rid } : {}),
			...newSchoolSeason(s, season, prev?.cash ?? 0),
			nilBudget: nilBudgetOf(s),
			nilPayroll: payrolls.get(s.sid) ?? 0,
			// A coached school's: the athletic director's mood so far
			// (carousel.ts), as BBGM carries the user's team's.
			...(coached.has(s.sid)
				? { ownerMood: now?.ownerMood ?? carriedMood(prev) }
				: {}),
		} as any);
	}
};

// His NIL this season on his school (school.paid, for his player page), as
// BBGM keeps what each season of a contract paid. Written with the
// preseason's own update of everyone at a school (collegePreseason), so the
// season's start only saves a player whose deal changed since. True if it
// changed.
const notePaidNil = (p: PlayerWithoutKey, season: number) => {
	const school = p.school;
	if (!school || school.exit !== undefined || school.year0 > season) {
		return false;
	}
	const nil = school.nil ?? 0;
	const row = school.paid?.at(-1);
	if (
		row &&
		row.season === season &&
		row.sid === school.sid &&
		row.nil === nil
	) {
		return false;
	}
	const paid = (school.paid ?? []).filter((row) => row.season < season);
	paid.push({ season, sid: school.sid, nil });
	school.paid = paid;
	return true;
};

// The schools arriving in this league in a preseason (a new college league,
// League Settings' Turn On College, or the preseason after it was turned on
// mid-season): their rosters, and their rows for the season.
export const enableCollegeLevelNow = async () => {
	await enableCollegeLevel();
	await putSchoolSeasonRows();
	// Their players come at this season's ratings: with daily progs, their
	// years open now (dailyProgsLeague.ts openArrivedYears).
	await openArrivedYears(await collegeLevelPlayers());
};

// Pro regular season start: every school's row for the season, and the
// college schedule over the pro calendar.
export const startCollegeSeason = async () => {
	if (!collegeLevelOn()) {
		return;
	}
	const schools = await idb.cache.schools.getAll();
	if (schools.length === 0) {
		return;
	}
	const season = g.get("season");
	// The schools' first season: a league whose schools arrived before real
	// prospects went to college (2026-12-07) gets them now.
	await placeRealProspects();
	// Real high schoolers' colleges hidden till they're recruited.
	await hideRealProspects();
	await placeCollegePlayers();
	// The schools' first season: a league whose schools arrived before
	// starting rosters had NIL deals (2026-12-07) gets them now.
	if (season === g.get("collegeDraftFrom")) {
		await seedStartingNil();
	}
	// Deals from before NIL was rebuilt on real money (2026-12-08).
	await repriceNil();
	// Each player's NIL this season, kept for his player page (most were
	// written at the preseason).
	for (const p of await collegeLevelPlayers()) {
		if (notePaidNil(p, season)) {
			await idb.cache.players.put(p);
		}
	}
	await refreshSchoolBudgets();
	await putSchoolSeasonRows();
	await pruneBoxScores();
	forgetAhead();
	const { brackets, eventDays } = makeEvents(schools, season);
	// The season's games, by BBGM's schedule maker with the college rules
	// (collegeLevel/schedule.ts), into the schedule store in place of last
	// season's, as the pros' are.
	const { tids, dates, college } = seasonCore.newCalendarSchedule(
		schools,
		undefined,
		undefined,
		{ eventDays, season },
	);
	await seasonCore.setSchedule(tids, dates, college);
	await startCollegeTournaments(brackets, season);
	// The events' first games.
	await advancePostseason();
	// Each college night's pro day.
	await saveCollegeDayMap(await makeCollegeDayMap({ eventDays, fresh: true }));
	await savePreseasonEfficiency();
	await preseasonPoll();
	await preseasonBracketology();
	await startRecruitingClass();
	await refreshSchoolBar();
};

// THE COLLEGE LEAGUE'S DAYS, ON BBGM'S DAY LOOP (game/play.ts). Each college
// night is a day of the college league, played as BBGM plays a day: its
// games (sim.ts: BBGM's team loading, game sim and writers), then the next
// games of its brackets (postseason.ts, as BBGM makes the next playoff day
// after a day's games), and its bracketology. The nights go with the pro
// days (proDays.ts): the game loop plays a pro day's nights after that
// day's pro games and before the day is counted down (playCollegeDay), so
// the night's injuries heal after its games, as a pro team's do. Each
// night's news is dated to its own night (a date the pros don't play, like
// Thanksgiving, goes with their next day, proDays.ts). Plays every night
// through `lastNight`; returns the games still to come.
export const playCollegeNights = async (
	lastNight: number,
	fenceDay?: number,
) => {
	const t0 = performance.now();
	const season = g.get("season");
	const dated = collegeNightsDated(season);
	let numGames = 0;
	let numDays = 0;
	while (true) {
		const all = await idb.cache.collegeSchedule();
		let day = Infinity;
		for (const game of all) {
			day = Math.min(day, game.day);
		}
		if (all.length === 0 || day > lastNight) {
			// (A bracket whose next games are made from what's been played:
			// they can be tonight's too.)
			if (await advancePostseason()) {
				continue;
			}
			noteCollege(performance.now() - t0, numGames, numDays);
			return all;
		}
		numDays += 1;
		const night = await sweepPlayed(all.filter((game) => game.day === day));
		numGames += night.length;
		await duringNight(
			dated ? collegeDayDate(season, day) : undefined,
			async () => {
				await playNight(night, undefined, fenceDay);
				await advancePostseason(day);
				await bracketologyTick(day);
			},
		);
	}
};

// Which of these games on the schedule have a result saved.
const alreadyPlayed = async (games: CollegeScheduleGame[]) => {
	if (games.length === 0) {
		return new Set<number>();
	}
	const gids = games.map((game) => game.gid);
	// (The cache's first: heldTillSaved in db/Cache.ts.)
	const saved = new Set(
		Object.keys(await idb.cache.collegeGamesByKey()).map(Number),
	);
	for (const gid of await idb.league.getAllKeys(
		"games",
		IDBKeyRange.bound(Math.min(...gids), Math.max(...gids)),
	)) {
		saved.add(gid);
	}
	return new Set(orphanedScheduleGids(games, (gid) => saved.has(gid)));
};

// GAMES ALREADY PLAYED, STILL ON THE SCHEDULE: taken off it before a night
// is played, as BBGM sweeps a day's before playing it (game/play.ts,
// game/orphanedSchedule.ts), so a game whose result came in from a league
// mate's device without its schedule row's deletion (one of theirs played
// on its own, playOwnCollegeGame) is never played twice. Returns the
// night's games still to play.
const sweepPlayed = async (night: CollegeScheduleGame[]) => {
	if (night.length === 0) {
		return night;
	}
	const orphaned = await alreadyPlayed(night);
	if (orphaned.size === 0) {
		return night;
	}
	syncDebugLog("schedule:orphans-swept", {
		day: night[0]!.day,
		gids: [...orphaned],
	});
	for (const gid of orphaned) {
		await idb.cache.schedule.delete(gid);
	}
	return night.filter((game) => !orphaned.has(game.gid));
};

// One college night's games, in batches with each school once, as a sim
// batch loads every school once. `live`: the one being watched (first, so
// its play-by-play comes back from the first batch).
const playNight = async (
	night: CollegeScheduleGame[],
	live?: number,
	fenceDay?: number,
) => {
	let left = [...night].sort(
		(a, b) => Number(b.gid === live) - Number(a.gid === live),
	);
	// Each CPU school's call on its hurt players (smart CPU).
	await planSchoolPlayThrough(night[0]?.day ?? 0);
	// Its recap video's games (recapReels.ts).
	const reels = collegeReelPicks(night);
	let playByPlay: unknown[] | undefined;
	while (left.length > 0) {
		const seen = new Set<number>();
		const batch = [];
		const later = [];
		for (const game of left) {
			if (seen.has(game.homeTid) || seen.has(game.awayTid)) {
				later.push(game);
			} else {
				seen.add(game.homeTid);
				seen.add(game.awayTid);
				batch.push(game);
			}
		}
		playByPlay =
			(await simCollegeGames(batch, live, reels, fenceDay)) ?? playByPlay;
		left = later;
	}
	return playByPlay;
};

// TONIGHT'S COLLEGE NIGHTS (the ones that go with the next pro day), while
// the pro regular season is on: through which college day. Their games can
// be watched live or simmed, as tonight's pro games can.
export const collegeTonightThrough = async () => {
	if (!collegeLevelOn() || !COLLEGE_PHASES.has(g.get("phase"))) {
		return undefined;
	}
	return (await collegeClock())?.tonightThrough;
};

// TONIGHT'S COLLEGE GAMES: the ones played with the next pro day. In a
// shared league the pro day's sim-day fence claim covers them too
// (game/play.ts), so a league mate's own college game (playOwnCollegeGame)
// and the day can never both play one.
export const collegeGidsTonight = async () => {
	const through = await collegeTonightThrough();
	if (through === undefined) {
		return [];
	}
	const tonight = (await idb.cache.collegeSchedule()).filter(
		(game) => game.day <= through,
	);
	// (Not one played already, its row left behind: its claim is over, and
	// asking for it again would have the whole day refused.)
	const played = await alreadyPlayed(tonight);
	return tonight.map((game) => game.gid).filter((gid) => !played.has(gid));
};

// Whether the next pro day has college games with it (the college side's
// "One day (live)" goes to them).
export const collegeGamesTonight = async () => {
	const through = await collegeTonightThrough();
	return (
		through !== undefined &&
		(await idb.cache.collegeSchedule()).some((game) => game.day <= through)
	);
};

// ONE COLLEGE GAME OF TONIGHT'S, WATCHED LIVE OR SIMMED, AS ONE PRO GAME IS
// (game.play with its gid): that game alone is played, the watched one with
// every play kept and its replay saved (sim.ts). Its night's other games
// stay on the schedule for the day, as a pro day's do, and are played with
// the pro day (playCollegeDay) or one at a time like this. Tonight's earlier
// nights (a pro day can carry more than one, proDays.ts) are played first,
// days going in order. Returns the watched game's play-by-play; nothing if
// the game isn't tonight's.
// In a shared league (fence): claimed first, as a slice of the pro day
// these nights go with, so no league mate's own game of theirs is played
// twice (sync/simDayFence.ts); not granted, nothing is played.
export const playCollegeGameNight = async (
	gid: number,
	live: boolean,
	fence?: (proDay: number, gids: number[]) => Promise<boolean>,
) => {
	const through = await collegeTonightThrough();
	if (through === undefined) {
		return undefined;
	}
	const [game] = await sweepPlayed(
		(await idb.cache.collegeSchedule()).filter((game) => game.gid === gid),
	);
	if (!game || game.day > through) {
		return undefined;
	}
	const proDay = (await collegeClock())?.proToday;
	if (fence) {
		// (Every game this plays: the nights before its own, and it.)
		const gids = (await idb.cache.collegeSchedule())
			.filter((other) => other.day < game.day || other.gid === gid)
			.map((other) => other.gid);
		if (proDay === undefined || !(await fence(proDay, gids))) {
			return undefined;
		}
	}
	const fenceDay = fence ? proDay : undefined;
	const t0 = performance.now();
	await playCollegeNights(game.day - 1, fenceDay);
	const one = (await idb.cache.collegeSchedule()).find(
		(other) => other.gid === gid,
	);
	if (!one) {
		return undefined;
	}
	const playByPlay = await playNight([one], live ? gid : undefined, fenceDay);
	await advancePostseason(game.day);
	await refreshSchoolBar();
	noteCollege(performance.now() - t0, 1, 0);
	return { playByPlay };
};

// ONE LEAGUE MATE'S COLLEGE GAME, ON ITS OWN (Alex 12-08: in a shared
// league, the school a device coaches or follows, watched or simmed for fun
// where someone else is in charge of simming, as the pros' own game is):
// only it, claimed first as its own slice of the pro day tonight's nights go
// with (sync/simDayFence.ts). The rest of its night is played with the pro
// day, and the brackets move on then (advancePostseason goes by what's been
// played). Only a game of the first night still to play (an earlier night's
// results could change it - not one that's over already, a game of it left
// behind on this device); otherwise, or not granted, nothing is played.
export const playOwnCollegeGame = async (
	gid: number,
	live: boolean,
	fence: (proDay: number, gids: number[]) => Promise<boolean>,
) => {
	const through = await collegeTonightThrough();
	const clock = await collegeClock();
	if (through === undefined || clock === undefined) {
		return undefined;
	}
	const all = await idb.cache.collegeSchedule();
	const [game] = await sweepPlayed(all.filter((row) => row.gid === gid));
	if (
		!game ||
		game.day > through ||
		all.some((row) => row.day < game.day && row.day > clock.playedThrough)
	) {
		return undefined;
	}
	if (!(await fence(clock.proToday, [gid]))) {
		return undefined;
	}
	const t0 = performance.now();
	const playByPlay = await playNight(
		[game],
		live ? gid : undefined,
		clock.proToday,
	);
	await refreshSchoolBar();
	noteCollege(performance.now() - t0, 1, 0);
	return { playByPlay };
};

// Pro days to play for this day's college nights to be tonight's (Sim to
// day on the college Daily Schedule: a day as it shows, a college night's
// date or the pro day it goes with). 0 if they already are.
export const proDaysToCollegeDay = async (day: number) => {
	if (!collegeLevelOn()) {
		return 0;
	}
	const nights = collegeDaysShownAs(g.get("season"), day);
	return proDaysBefore(nights[0] ?? day);
};

// THE COLLEGE LEAGUE'S GAMES OF A PRO DAY (game/play.ts, once the day's pro
// games are played and before the day is counted down): the college nights
// that go with it (proDays.ts), each a day of its own (playCollegeNights).
// Only while the pro regular season is on (the rest of the college season is
// played when it ends, finishCollegeRegularSeason).
export const playCollegeDay = async () => {
	if (!collegeLevelOn() || !COLLEGE_PHASES.has(g.get("phase"))) {
		return;
	}
	// (The day's pro games are off the schedule now: the nights played
	// through are this day's too. No pro day left: the rest of them.)
	const clock = await collegeClock({ dayOver: true, save: true });
	await playCollegeNights(clock?.playedThrough ?? Infinity);
};

// A DATE ONLY COLLEGE PLAYS ON (the pros' All-Star break, a holiday;
// proDays.ts collegeOnlyDates), as a day of its own (game/play.ts): its
// night's games, then the college's end of the day. The pros have nothing
// to count down: their next night counts the dates passed (calendarTicks.ts).
export const playCollegeOnlyDay = async (
	night: number,
	conditions?: Conditions,
) => {
	await playCollegeNights(night);
	await collegeDayEnd(conditions, night);
};

// The college-only steps of a night, after its games (and its pro day's):
// the Top 25 when a week's poll is due, bracketology, recruiting.
export const collegeNightTicks = async (night: number) => {
	await pollTick(night);
	await bracketologyTick(night);
	await recruitingTick(night);
};

// THE END OF A DAY FOR THE COLLEGE LEAGUE (game/play.ts countDownDay, after
// the pros' own end of day, as BBGM's college mode does its recruiting and
// poll days there): the college-only steps of the nights played, the
// schools' rosters and the top bar. Then tonight's college games (the next
// pro day's) go off to the second worker, to be played while this worker
// plays that pro day (helper.ts), from the rosters they'll be played with.
// `night`: a date only college plays on, its night just played (playCollegeOnlyDay).
export const collegeDayEnd = async (
	conditions?: Conditions,
	night?: number,
) => {
	if (!collegeLevelOn() || !COLLEGE_PHASES.has(g.get("phase"))) {
		return;
	}
	await repriceNil();
	const clock = await collegeClock({ dayOver: true, save: true });
	const ticksThrough = night ?? clock?.playedThrough;
	if (ticksThrough !== undefined && Number.isFinite(ticksThrough)) {
		await collegeNightTicks(ticksThrough);
	}
	await placeCollegePlayers();
	await refreshSchoolBar();
	if (conditions?.hostID !== undefined && clock !== undefined) {
		const tonight = (await idb.cache.collegeSchedule()).filter(
			(game) => game.day <= clock.tonightThrough,
		);
		if (tonight.length > 0) {
			const t0 = performance.now();
			// (Sent with the calls on their hurt players made for them.)
			await planSchoolPlayThrough(clock.tonightThrough);
			await sendAhead(tonight, conditions.hostID);
			noteCollege(performance.now() - t0, 0, 0);
		}
	}
};

// TURNED ON WITH THE PRO SEASON UNDER WAY (League Settings' Turn On College
// in the regular season, Alex 2026-12-07): the schools arrive as at a
// preseason, the college season starts as it would have with the pros' first
// day (each night with the pro day it would have gone with, proDays.ts), and
// every night already past is played, in order - with the week's Top 25,
// bracketology and recruiting after it, and its news dated to it - as the
// pro days played would have. Then it carries on with the pros' next day.
// `progress`: the nights done, of how many. Returns how many.
export const catchUpCollegeSeason = async (
	progress?: (done: number, of: number) => Promise<void>,
) => {
	await enableCollegeLevelNow();
	await startCollegeSeason();
	const season = g.get("season");
	const clock = await collegeClock({ dayOver: true, save: true });
	if (!clock) {
		// (No pro days left in the regular season: the college one is played
		// out as the playoffs start, finishCollegeRegularSeason.)
		return 0;
	}
	// (Turned on past the pro day its last night goes with - the pros'
	// last days in a league without Real Calendar, whose map ends a day or
	// two before theirs - the clock has every night played, Infinity: the
	// season's nights are the map's.)
	const nights = Math.min(
		clock.playedThrough,
		collegeDayMap(season)?.days.length ?? 0,
	);
	const dated = collegeNightsDated(season);
	// Injuries go down at the end of each pro day played, after its nights,
	// as that day's countdown would have taken them down (injuryDays.ts): by
	// the classic days it came to - on the calendar the clock's days since
	// the night before, else one (calendarTicks.ts nightTick).
	// (The clock from the dates the nights went with, proDaysPlayed: a
	// league whose box scores of those days aren't kept has them too.)
	const days = collegeDayMap(season)?.days ?? [];
	const proDays = await proDaysPlayed();
	const injuryClock = dated
		? calendarClock({
				games: proDays.flatMap(({ day, date }) =>
					date === undefined
						? []
						: [
								{
									season,
									day,
									date,
									playoffs: false,
									teams: [{ tid: 0 }, { tid: 1 }],
								},
							],
				),
				schedule: await idb.cache.schedule.getAll(),
				season,
				phase: g.get("phase"),
				classicDays: storedClassicDays(),
			})
		: undefined;
	let counted = 0;
	let countedDate: string | undefined;
	const countDownThrough = async (proDay: number) => {
		while (counted < proDays.length && proDays[counted]!.day <= proDay) {
			const { date } = proDays[counted]!;
			await countDownCollegeInjuries(
				injuryClock && date !== undefined
					? ticksBetween(injuryClock, countedDate, date)
					: 1,
			);
			countedDate = date ?? countedDate;
			counted += 1;
		}
	};
	for (let night = 1; night <= nights; night++) {
		// (The pro days before this night's: over.)
		await countDownThrough((days[night - 1] ?? Infinity) - 1);
		await playCollegeNights(night);
		await duringNight(dated ? collegeDayDate(season, night) : undefined, () =>
			collegeNightTicks(night),
		);
		await progress?.(night, nights);
	}
	await countDownThrough(Infinity);
	await refreshCollegeInjuryDays(await currentDayCount());
	await placeCollegePlayers();
	await refreshSchoolBar();
	return nights;
};

// A COLLEGE SEASON WITH NO PRO DAYS TO GO WITH (College History's,
// history.ts: a season from before the schools arrived, its pro one long
// over): every night in order on its own date, with the week's Top 25,
// bracketology and recruiting after it as a caught-up night has, and
// injuries counted down between nights by the calendar days in between at
// the classic rate a pro season's clock goes at (calendarTicks.ts), as they
// would have been with the pro days. `progress`: the nights done, of how
// many.
export const playCollegeSeasonAlone = async (
	progress?: (done: number, of: number) => Promise<void>,
) => {
	const season = g.get("season");
	let lastNight = collegeCalendar(season).titleGame;
	for (const game of await idb.cache.collegeSchedule()) {
		lastNight = Math.max(lastNight, game.day);
	}
	let owed = 0;
	let before: string | undefined;
	for (let night = 1; night <= lastNight; night++) {
		const date = collegeDayDate(season, night);
		if (before !== undefined) {
			owed += daysBetween(before, date) * DEFAULT_REGULAR_SEASON_RATE;
			const ticks = Math.floor(owed);
			owed -= ticks;
			await countDownCollegeInjuries(ticks);
		}
		before = date;
		await playCollegeNights(night);
		await duringNight(date, () => collegeNightTicks(night));
		await progress?.(night, lastNight);
	}
	await placeCollegePlayers();
};

// The pro regular season is over: whatever's left of the college one.
export const finishCollegeRegularSeason = async () => {
	if (!collegeLevelOn()) {
		return;
	}
	await playCollegeNights(Infinity);
	await finalPoll(REGULAR_SEASON_LAST_DAY);
	await recruitingTick(REGULAR_SEASON_LAST_DAY);
	await gradeSeasons(g.get("season"));
	// The coach's letter and the carousel (carousel.ts).
	await evaluateCoach(g.get("season"));
	// (Nothing more till the pros' Finals are over: the college offseason
	// runs alongside theirs, Stay or Leave from their draft lottery - Alex,
	// 2026-12-08.)
	await placeCollegePlayers();
	await refreshSchoolBar();
};

// Each pro offseason phase from the draft (the draft, after it, re-signing,
// free agency): Stay or Leave's end the first time (the draft, before its
// class is made: stayOrLeaveEnd), then a round of the transfer portal.
export const collegeOffseasonTick = async () => {
	if (!collegeLevelOn()) {
		return;
	}
	await repriceNil();
	// (Its portal open already: a league saved after the old order's season
	// end at the draft lottery, or Stay or Leave over.)
	if (!portalOpen()) {
		await stayOrLeaveEnd();
		return;
	}
	await portalTick();
	await placeCollegePlayers();
};

// THE COLLEGE OFFSEASON RUNS ALONGSIDE THE PROS' (Alex, 2026-12-08): both
// seasons are over once the pros' Finals are (the college one played out by
// the end of the pros' regular season), and from their draft lottery the
// college's steps go with theirs: Stay or Leave before the draft (every
// returning player decides then: back, the portal, or the draft), the
// transfer portal from the draft through free agency, signing day at the
// preseason. (Before the draft because the draft comes before the pros'
// re-signing: declarers make this year's draft.)

// The college season is over (the pros' draft lottery): its books are
// closed and Stay or Leave opens (stay.ts).
export const collegeSeasonEnd = async () => {
	if (!collegeLevelOn()) {
		return;
	}
	const t0 = performance.now();
	const season = g.get("season");
	// Everyone's advanced stats for the season (after each night only those
	// who played had theirs done), and each school's average age and team
	// rating, kept on its season as a pro team's are when its season ends.
	await advStats({ college: true });
	await keepSchoolSeasonEnd(season);
	await saveFinalEfficiency(season);
	// (Graded when the national title game was played, unless the college
	// level arrived since.)
	await gradeSeasons(season);
	await updatePrestige(season);
	// (Given when the regular season ended, unless the college level arrived
	// since - awards.ts.)
	await doCollegeAwards(season);
	await fillOpenings();
	await openStayOrLeave();
	await placeCollegePlayers();
	await refreshSchoolBar();
	noteCollege(performance.now() - t0, 0, 0);
};

// Stay or Leave is over (the pros' draft starts): seniors out of
// eligibility leave, and so do the underclassmen going pro. The best of them
// make the draft class (draftClass.ts), up to its size; underclassmen who
// don't make it go back to school, seniors who don't retire. In a season
// whose class is real players, seniors retire and underclassmen stay (Alex,
// 2026-12-07). Those who retire stay full players (Alex, 2026-12-04), their
// death years drawn now (deaths.ts). Then the transfer portal opens.
const stayOrLeaveEnd = async () => {
	const t0 = performance.now();
	const season = g.get("season");
	const players = await collegeLevelPlayers();
	const leavers: { p: Player; senior: boolean }[] = [];
	// Real players whose real class the league keeps, in their draft year
	// (or out of eligibility): all to the draft.
	const realToDraft: { p: Player; senior: boolean }[] = [];
	for (const p of players) {
		if (!p.school || p.recruit || p.school.exit !== undefined) {
			continue;
		}
		const year = season - p.school.year0 + 1;
		if (keepsRealDraftYear(p)) {
			if (realDraftYear(p) <= season || year >= COLLEGE_SEASONS) {
				realToDraft.push({ p, senior: true });
			}
		} else if (year >= COLLEGE_SEASONS) {
			leavers.push({ p, senior: true });
		}
	}
	// Who comes back, who's gone to the draft, who's in the portal (stay.ts).
	const { declared, portal, asks, why } = await resolveStayOrLeave();
	for (const p of declared) {
		leavers.push({ p, senior: false });
	}

	const classPlayers = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.draft.year === season);
	const split = collegeFeedsDraft(season, [
		...classPlayers,
		...realToDraft.map(({ p }) => p),
	])
		? splitLeavers(leavers, classPlayers)
		: // A class of real players: underclassmen stay in school (none
			// declare then: declare.ts boardRows), seniors' careers end.
			{ toDraft: [], retire: leavers.filter(({ senior }) => senior) };
	const toDraft = [...realToDraft, ...split.toDraft];
	const { retire } = split;
	// Underclassmen going pro with no room in the class: they withdraw, back
	// at school on their ask (as one his coach talked back would be).
	const going = new Set([...toDraft, ...retire].map(({ p }) => p.pid));
	for (const { p, senior } of leavers) {
		if (!senior && !going.has(p.pid)) {
			p.school!.nil = asks.get(p.pid) ?? p.school!.nil;
			await idb.cache.players.put(p);
			await logDraftMove(p, p.school!.sid, "withdrew");
			await logReSigned(p, p.school!.sid, p.school!.nil ?? 0, season + 1);
		}
	}

	// Careers over: the great ones into the College Hall of Fame
	// (hallOfFame.ts), saved below.
	await inductCollegeHof([...toDraft, ...retire].map(({ p }) => p));
	for (const { p } of toDraft) {
		// (Graduates' schools check as they leave: portal.ts leaveCollege.)
		await checkSchoolJerseyRetirement(p);
		enterDraft(p);
		// (Valued as the draft takes him: as of now.)
		await player.updateValues(p);
		await idb.cache.players.put(p);
		await logDraftMove(p, p.school!.sid);
	}
	for (const { p } of retire) {
		await leaveCollege(p, "graduated", season);
	}
	await signingDay(new Set(portal.map((p) => p.pid)));
	await openPortal(portal, why);
	await placeCollegePlayers();
	noteCollege(performance.now() - t0, 0, 0);
};

// Preseason: the college level arrives if it was just switched on; otherwise
// everyone develops a year and the freshman class fills the open spots.
export const collegePreseason = async () => {
	// Turned on in League Settings since the last preseason (api
	// turnOnCollegeLevel): it starts now.
	if (g.get("collegeLevelPending") && __SPORT === "basketball") {
		await league.setGameAttributes({
			collegeLevel: true,
			collegeLevelPending: false,
		});
	}
	if (!collegeLevelOn()) {
		return;
	}
	if ((await idb.cache.schools.getAll()).length === 0) {
		await enableCollegeLevelNow();
		return;
	}
	const t0 = performance.now();
	await repriceNil();
	// Transfers join their new schools before anyone develops there.
	await closePortal();
	await placeCollegePlayers();
	// Before anything reads the schools' conferences this season.
	await realignConferences();
	const season = g.get("season");
	const schools = await idb.cache.schools.getAll();
	// Coaching levels (budget.ts): a program's size with the Budget setting
	// off, its spending over the last three seasons played with it on.
	const coachingLevels = new Map<number, number>();
	const rowsOf = g.get("budget")
		? await lastThreeRowsAll(season - 1)
		: () => undefined;
	for (const s of schools) {
		coachingLevels.set(
			s.sid,
			await schoolLevelLastThree(s, "coaching", rowsOf(s.sid)),
		);
	}
	// High schoolers committed when college arrived, enrolling now.
	let committedArrived = 0;
	for (const p of await collegeLevelPlayers()) {
		// (Committed to a school for a later season: still in high school.)
		if (!p.school || p.school.year0 > season) {
			continue;
		}
		// A year older: develop takes his age from his ratings' season. A
		// recruited freshman's ratings are already his freshman ones
		// (recruiting.ts). Everyone else keeps last season's ratings and gets
		// a new row for this one, as pros do (Alex's stage 26 card).
		const freshman = p.school.year0 === season && p.school.from === undefined;
		const signee = freshman && !!p.school.recruited;
		// A high schooler committed to a school when college arrived
		// (setup.ts convertMadeUpClasses), his ratings still those of the
		// draft class he was in: taken to this season's, as a prospect's are
		// when he enrolls (setup.ts enrollProspect), his face already his age
		// now.
		const committed = freshman && !p.school.recruited;
		if (committed) {
			committedArrived += 1;
		}
		await keepRealTarget(p);
		// A year of daily progs left open from last season ends on its own
		// row first.
		await closeLeftoverYear(p);
		const lastRow = p.ratings.at(-1)!;
		if (committed) {
			await enrollProspect(p);
		} else if (
			signee ||
			lastRow.season >= season ||
			lastRow.season < season - 1
		) {
			// (A signee's high school row, or a row that isn't last season's:
			// it becomes this season's, as before.)
			lastRow.season = season;
		} else {
			player.addRatingsRow(p);
		}
		// The scouts have another season of him to go on (a signee: his
		// first).
		const row = p.ratings.at(-1)!;
		row.fuzz = scoutedFuzz(row.fuzz, 1);
		if (!signee && !committed) {
			if (dailyProgsOn()) {
				// This year's progs a little every day to the end of the college
				// regular season, College Real Player Determinism (realProgs.ts) part
				// of the year's formula.
				const pull = await realProgsPull(p, season);
				await startDailyYear(
					p,
					coachingLevels.get(p.school.sid),
					pull
						? [
								{
									weight: pull.weight,
									to: DAILY_KEYS.map((key) => pull.to[key] ?? null),
								},
							]
						: [],
				);
			} else {
				await player.develop(p, 1, false, coachingLevels.get(p.school.sid));
				// College Real Player Determinism (realProgs.ts).
				if (await steerRealProgs(p, season)) {
					await player.develop(p, 0);
				}
			}
		}
		// A year older, as a pro's is (newPhasePreseason): a signee too, a high
		// school senior's face when he was recruited.
		if (!committed) {
			agePlayerFace(p, season);
		}
		await player.updateValues(p);
		notePaidNil(p, season);
		await idb.cache.players.put(p);
	}

	// Arriving from draft classes, with this season's ratings already: this
	// freshman class's pros, as far as they go.
	let arrived = committedArrived;
	const fromNow = g.get("collegeDraftFrom") === undefined;
	if (fromNow) {
		// Schools from before college fed the draft: it does from now on.
		await league.setGameAttributes({ collegeDraftFrom: season });
	}
	// Real classes too, once the league has college replace them (a class
	// already converted has nothing left to move).
	let madeUpFromReal = 0;
	if (fromNow || collegeReplacesReal()) {
		const converted = await convertMadeUpClasses(schools);
		for (const n of converted.taken.get(season)?.values() ?? []) {
			arrived += n;
		}
		madeUpFromReal = converted.madeUpFromReal.get(season) ?? 0;
	}

	const rosterCounts = new Map(schools.map((s) => [s.sid, 0]));
	const rosterCountsPlayers = await collegeLevelPlayers();
	for (const p of rosterCountsPlayers) {
		// (Not those committed for a later season.)
		if (p.school && p.school.year0 <= season) {
			rosterCounts.set(p.school.sid, (rosterCounts.get(p.school.sid) ?? 0) + 1);
		}
	}
	const openSpotsFor = () =>
		new Map(
			schools.map((s) => [
				s.sid,
				Math.max(0, ROSTER_SIZE - (rosterCounts.get(s.sid) ?? 0)),
			]),
		);

	// The incoming freshmen: the class recruited last season (recruiting.ts),
	// with walk-ons wherever a roster is still short. A league from before
	// recruiting (or that turned college on since) gets a class as before.
	// (A class College History doesn't make, history.ts: walk-ons only.)
	const recruited =
		historyClosedClass(season) ||
		rosterCountsPlayers.some(
			(p) => p.school?.year0 === season && p.school.recruited,
		);
	const classSize = recruited
		? [...openSpotsFor().values()].reduce((a, b) => a + b, 0)
		: classSizeFor(schools.length);
	const recruits: PlayerWithoutKey[] = [];
	for (let i = 0; i < classSize; i++) {
		recruits.push(await genFreshman(season, 0));
	}
	await calibrateClass(
		recruits,
		recruited ? 0 : classPros(season),
		recruited,
		recruited
			? undefined
			: {
					...classAmongReal(
						season,
						await realFilledDraftYears(),
						rosterCountsPlayers.filter((p) => p.school?.year0 === season),
						madeUpFromReal,
					),
					already: arrived,
				},
	);
	if (!recruited) {
		await markClassesFitFrom(season);
	}
	recruits.sort((a, b) => b.value - a.value);
	giveHomeStates(recruits);
	const openSpots = openSpotsFor();
	for (const [i, p] of placeClass(
		recruits,
		schools,
		openSpots,
		season,
	).entries()) {
		// A class of old by its rank in it (placed best first); walk-ons
		// unranked.
		if (!recruited) {
			p.school!.stars = starsForRank(i + 1, recruits.length);
		}
		await player.updateValues(p as Player);
		notePaidNil(p, season);
		const pid = await idb.cache.players.add(p);
		settleFace(p);
		// Walk-ons filling the rosters the recruiting class left short, each
		// a signing of his school's. (Not a class from before recruiting:
		// those are the rosters themselves.)
		if (recruited && p.school) {
			await logWalkOn(p, pid, p.school.sid, season);
		}
	}
	// This season's signees and transfers onto their schools' rosters.
	await placeCollegePlayers();
	await putSchoolSeasonRows();
	noteCollege(performance.now() - t0, 0, 0);
};
