import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import type { CollegeScheduleGame } from "../../common/collegeTypes.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { collegeDayDate, schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player, team } from "../core/index.ts";
import {
	getCollegeGameDays,
	getCollegeGamesOnDay,
	lastCollegeGameDay,
} from "../core/collegeLevel/read.ts";
import { makeSchools } from "../core/collegeLevel/setup.ts";
import { tickerItemsFor } from "../util/updateTickerItems.ts";
import { collegeWatchScope } from "../core/collegeLevel/watchScope.ts";
import { watchBarGames } from "../core/collegeLevel/topBar.ts";
import {
	collegeGamesTonight,
	collegeGidsTonight,
	playOwnCollegeGame,
} from "../core/collegeLevel/season.ts";
import type { View } from "../../common/types.ts";
import dailySchedule from "./dailySchedule.ts";
import scheduleView, { getUpcoming } from "./schedule.ts";
import { dropPlayedScheduleRows } from "../core/sync/v2/applyVersion.ts";
import gameLogView from "./gameLog.ts";
import { getCalendarIfDated } from "./calendar.ts";
import {
	advancePostseason,
	eventNightsToCome,
	eventRounds,
	startCollegeTournaments,
} from "../core/collegeLevel/postseason.ts";

// The pro Daily Schedule view, on a college night (route type "college").
const collegeDailySchedule = async (
	inputs: Record<string, unknown>,
): Promise<View<"dailySchedule"> & { schools: Record<number, unknown> }> =>
	(dailySchedule as any).load({
		inputs: { ...inputs, college: true },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

// The college Daily Schedule and a college-only league's ticker: a night's
// games league-wide, read off the day index and the cache together.

const SEASON = 2026;

const IDB_GLOBALS = [
	"IDBCursor",
	"IDBCursorWithValue",
	"IDBDatabase",
	"IDBIndex",
	"IDBKeyRange",
	"IDBObjectStore",
	"IDBOpenDBRequest",
	"IDBRequest",
	"IDBTransaction",
] as const;
const previousGlobals = new Map<string, unknown>();

beforeAll(async () => {
	for (const name of [...IDB_GLOBALS, "indexedDB"]) {
		previousGlobals.set(name, (globalThis as any)[name]);
	}
	for (const name of IDB_GLOBALS) {
		(globalThis as any)[name] = fakeIndexedDB[name];
	}
	globalThis.indexedDB = new fakeIndexedDB.IDBFactory();
	resetG();
	idb.league = await connectLeague(1);
});

afterAll(() => {
	idb.league.close();
	// @ts-expect-error
	idb.league = undefined;
	for (const [name, value] of previousGlobals) {
		if (value === undefined) {
			delete (globalThis as any)[name];
		} else {
			(globalThis as any)[name] = value;
		}
	}
});

const { confs, schools } = makeSchools();

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	await resetCache({});
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeConfs", confs);
	g.setWithoutSavingToDB(
		"schoolInfoCache",
		schools.map((s) => ({
			abbrev: s.abbrev,
			region: s.region,
			name: s.name,
			cid: s.cid,
		})),
	);
	for (const s of schools.slice(0, 12)) {
		await idb.cache.schools.put(s);
		await putLegacySchoolSeason(schoolSeason(s.sid, s.cid));
	}
});

const schoolSeason = (sid: number, cid: number): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid,
	gp: 0,
	won: sid,
	lost: 1,
	wonConf: sid % 3,
	lostConf: 1,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 0,
	oppPts: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

// A box score line: points, rebounds and the rest at `pts` scale.
const boxRow = (
	pid: number,
	pts: number,
	injury?: string,
): (number | string)[] => {
	const stats: Record<string, number> = {
		gs: 1,
		min: 30,
		pts,
		fg: Math.round(pts / 2),
		fga: pts,
		orb: 2,
		drb: 5,
		ast: 3,
	};
	return [
		pid,
		`Player ${pid}`,
		"G",
		...COLLEGE_BOX_STATS.map((key) => stats[key] ?? 0),
		...(injury ? [injury] : []),
	];
};

const makeGameLegacy = (
	gid: number,
	day: number,
	homeSid: number,
	awaySid: number,
	homePts: number,
	awayPts: number,
	homeLines: (number | string)[][] = [],
): LegacyCollegeGame => {
	const home = {
		sid: homeSid,
		pts: homePts,
		ptsQtrs: [],
		stats: [],
		players: homeLines,
		won: 5,
		lost: 2,
	};
	const away = { sid: awaySid, pts: awayPts, ptsQtrs: [], stats: [] };
	const homeWon = homePts > awayPts;
	return {
		gid,
		season: SEASON,
		day,
		kind: "reg",
		overtimes: 0,
		teams: [home, away],
		won: homeWon
			? { sid: homeSid, pts: homePts }
			: { sid: awaySid, pts: awayPts },
		lost: homeWon
			? { sid: awaySid, pts: awayPts }
			: { sid: homeSid, pts: homePts },
	};
};
// The first argument is the game's number in the season (college gids are
// season * 100000 + n).
const makeGame = (...args: Parameters<typeof makeGameLegacy>) => {
	const [n, ...rest] = args;
	return proGameOfLegacy(makeGameLegacy(SEASON * 100000 + n, ...rest));
};
const nOf = (game: { gid: number }) => game.gid % 100000;

test("a night's games and the season's nights come from the day index and the cache", async () => {
	await idb.league.put("games", makeGame(1, 10, 0, 1, 70, 60));
	await idb.league.put("games", makeGame(2, 10, 2, 3, 70, 60));
	await idb.league.put("games", makeGame(3, 12, 4, 5, 70, 60));
	// Another season's.
	await idb.league.put("games", {
		...makeGame(4, 40, 4, 5, 70, 60),
		gid: (SEASON - 1) * 100000 + 4,
		season: SEASON - 1,
	});
	// Flushed and still in the cache, and not flushed yet.
	await idb.cache.games.put(makeGame(3, 12, 4, 5, 70, 60));
	await idb.cache.games.put(makeGame(5, 13, 6, 7, 70, 60));

	assert.deepStrictEqual(
		[...(await getCollegeGameDays(SEASON))].sort((a, b) => a[0] - b[0]),
		[
			[10, 2],
			[12, 1],
			[13, 1],
		],
	);
	assert.deepStrictEqual(
		(await getCollegeGamesOnDay(SEASON, 10)).map(nOf),
		[1, 2],
	);
	assert.strictEqual(await lastCollegeGameDay(SEASON), 13);
	assert.strictEqual(await lastCollegeGameDay(SEASON - 1), 40);
	assert.strictEqual(await lastCollegeGameDay(SEASON - 2), undefined);
});

test("the college Daily Schedule: tonight's games, the coach's school first, last night's results", async () => {
	g.setWithoutSavingToDB("userSid", 6);
	await idb.league.put(
		"games",
		makeGame(1, 10, 0, 1, 70, 60, [boxRow(100, 12), boxRow(101, 31)]),
	);
	await idb.league.put(
		"games",
		makeGame(2, 12, 2, 3, 80, 61, [boxRow(102, 20, "Sprained Ankle")]),
	);
	await idb.league.put("games", makeGame(3, 12, 6, 4, 55, 71));
	for (const [gid, homeSid, awaySid] of [
		[10, 8, 9],
		[11, 10, 6],
	] as const) {
		await idb.cache.schedule.put({
			gid: SEASON * 100000 + gid,
			day: 15,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	// The pros' next day, which tonight's college nights go with.
	await idb.cache.schedule.put({ gid: 1, day: 30, homeTid: 0, awayTid: 1 });
	// Each school's best player, for the cards of games to come.
	for (const [pid, sid, ovr] of [
		[200, 6, 50],
		[201, 6, 60],
		[202, 10, 45],
	] as const) {
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${pid}`,
		} as any);
		p.ratings.at(-1).ovr = ovr;
		// (The best as shown: no scouting fuzz.)
		p.ratings.at(-1).fuzz = 0;
		p.ratings.at(-1).season = SEASON;
		p.pid = pid;
		p.school = { sid, year0: SEASON };
		placeCollegePlayer(p, SEASON);
		await idb.cache.players.put(p);
	}
	// Still out with what he got hurt with.
	const hurt: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "C",
		lastName: "D",
	} as any);
	hurt.pid = 102;
	hurt.school = { sid: 2, year0: SEASON };
	placeCollegePlayer(hurt, SEASON);
	hurt.injury = { type: "Sprained Ankle", gamesRemaining: 4 };
	await idb.cache.players.put(hurt);

	// Tonight: the next night on the schedule.
	const today = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
	});
	assert.strictEqual(today.day, 15);
	assert.isTrue(today.isToday);
	assert.deepStrictEqual(
		today.upcoming.map((game) => game.gid),
		[SEASON * 100000 + 11, SEASON * 100000 + 10],
	);
	assert.strictEqual(today.upcoming[0]!.teams[1].tid, schoolTid(6));
	assert.strictEqual(
		today.topPlayers.playersByTid?.[schoolTid(6)]?.[0]?.pid,
		201,
	);
	assert.deepStrictEqual(
		today.nights.map((night) => [night.day, night.numGames, !!night.mine]),
		[
			[10, 1, false],
			[12, 2, true],
			[15, 2, true],
		],
	);
	assert.strictEqual(today.userSchoolTid, schoolTid(6));
	assert.isDefined(today.schools[schoolTid(10)]);

	// Last night: its results, records off the box score, its leaders.
	const yesterday = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		yesterday: true,
	});
	assert.strictEqual(yesterday.day, 12);
	assert.isFalse(yesterday.isToday);
	assert.deepStrictEqual(yesterday.completed.map(nOf), [3, 2]);
	assert.strictEqual(yesterday.completed[1]!.teams[0].won, 5);
	assert.strictEqual(yesterday.hub.performers[0]?.pid, 102);
	assert.deepStrictEqual(
		yesterday.hub.injuries.map((injury) => [injury.pid, injury.gamesRemaining]),
		// (How long, as the box score has it: an old one's says 1.)
		[[102, 1]],
	);
	// Every conference, the coach's school's shown first (no poll yet, so no
	// Top 25).
	const standings = yesterday.hub.standings!;
	assert.strictEqual(
		standings.confs.length,
		(g.get("collegeConfs") ?? []).length,
	);
	assert.isUndefined(standings.confs[0]!.top25);
	assert.isTrue(
		standings.confs[standings.selected!]!.teams.some(
			(t) => t.tid === schoolTid(6),
		),
	);

	// A night with no games goes to the next with some.
	const empty = await collegeDailySchedule({
		season: SEASON,
		day: 11,
		cid: undefined,
	});
	assert.strictEqual(empty.day, 12);

	// One conference's games.
	const cid = schools[2]!.cid;
	const conf = await collegeDailySchedule({ season: SEASON, day: 12, cid });
	assert.strictEqual(conf.cid, cid);
	assert.isTrue(
		conf.completed.every((game) =>
			game.teams.some((t) => schools[t.tid - schoolTid(0)]!.cid === cid),
		),
	);
});

test("tonight's college games: this device's school first, then the other coaches' schools", async () => {
	g.setWithoutSavingToDB("userSid", 6);
	g.setWithoutSavingToDB("collegeUserSids", [4, 6]);
	for (const [gid, homeSid, awaySid] of [
		[10, 8, 9],
		[11, 5, 4],
		[12, 10, 6],
	] as const) {
		await idb.cache.schedule.put({
			gid: SEASON * 100000 + gid,
			day: 15,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	await idb.cache.schedule.put({ gid: 1, day: 30, homeTid: 0, awayTid: 1 });

	const today = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
	});
	assert.deepStrictEqual(
		today.upcoming.map((game) => game.gid - SEASON * 100000),
		[12, 11, 10],
	);
});

test("last night, before any college game is played: the first night", async () => {
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 1,
		day: 15,
		homeTid: schoolTid(8),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);
	const yesterday = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		yesterday: true,
	});
	assert.strictEqual(yesterday.day, 15);
	assert.strictEqual(yesterday.upcoming.length, 1);
	assert.strictEqual(yesterday.date, "2025-11-04");
});

test("a college-only league's ticker: last night's games and the next night's, the coach's school first", async () => {
	g.setWithoutSavingToDB("userSid", 6);
	g.setWithoutSavingToDB("spectator", true);
	await idb.league.put("games", makeGame(1, 10, 0, 1, 70, 60));
	await idb.league.put("games", makeGame(2, 12, 2, 3, 80, 61));
	await idb.cache.games.put(makeGame(3, 12, 6, 4, 55, 71));
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 10,
		day: 15,
		homeTid: schoolTid(8),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 11,
		day: 16,
		homeTid: schoolTid(6),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);

	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	const items = await tickerItemsFor(true, { fresh: true });
	const scores = items.flatMap((item) => (item.type === "score" ? [item] : []));
	assert.deepStrictEqual(scores.map(nOf), [3, 2]);
	assert.strictEqual(scores[0]!.home.tid, schoolTid(6));
	assert.deepStrictEqual(
		items.flatMap((item) => (item.type === "upcoming" ? [item.key] : [])),
		[`up-${SEASON * 100000 + 10}`],
	);
});

test("a school's Schedule: its month calendar, played and to come, on its nights' dates", async () => {
	await idb.league.put("games", makeGame(1, 14, 0, 1, 70, 60));
	await idb.league.put("games", makeGame(2, 14, 2, 3, 70, 60));
	await idb.cache.games.put(makeGame(3, 16, 4, 5, 70, 60));
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 10,
		day: 20,
		homeTid: schoolTid(3),
		awayTid: schoolTid(0),
		kind: "reg",
	} as CollegeScheduleGame);
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 11,
		day: 22,
		homeTid: schoolTid(4),
		awayTid: schoolTid(5),
		kind: "reg",
	} as CollegeScheduleGame);

	const calendar = (await getCalendarIfDated(SEASON, schoolTid(0)))!;
	assert.isTrue(calendar.college);
	assert.deepStrictEqual(
		calendar.games.map((game) => [
			game.date,
			game.day,
			game.homeTid,
			game.awayTid,
			game.homePts,
			game.awayPts,
		]),
		[
			[collegeDayDate(SEASON, 14), 14, schoolTid(0), schoolTid(1), 70, 60],
			[
				collegeDayDate(SEASON, 20),
				20,
				schoolTid(3),
				schoolTid(0),
				undefined,
				undefined,
			],
		],
	);
	// Its game to come quotes the line its Upcoming Games box does; the one
	// played, its score.
	const quoted = (await getUpcoming({ tid: schoolTid(0) })).find(
		(game) => game.gid === SEASON * 100000 + 10,
	);
	assert.isDefined(quoted?.spread);
	assert.strictEqual(calendar.games[1]!.spread, quoted!.spread);
	assert.isUndefined(calendar.games[0]!.spread);
	// Every college night opens its Daily Schedule, its own or not.
	assert.deepStrictEqual(calendar.nightDays, {
		[collegeDayDate(SEASON, 14)]: 14,
		[collegeDayDate(SEASON, 16)]: 16,
		[collegeDayDate(SEASON, 20)]: 20,
		[collegeDayDate(SEASON, 22)]: 22,
	});
	// Its opponents' names, which the page doesn't have by tid.
	assert.strictEqual(
		calendar.teams?.[schoolTid(1)]?.abbrev,
		schools[1]!.abbrev,
	);
	assert.strictEqual(
		calendar.teams?.[schoolTid(3)]?.abbrev,
		schools[3]!.abbrev,
	);

	// Its games' networks, as a pro team's national games show on its
	// calendar: the league's college networks' pick, one tag a network. None
	// without college networks.
	assert.isUndefined(calendar.games[0]!.national);
	g.setWithoutSavingToDB("collegeNetworks", [
		{ network: "CBN", logo: "https://example.com/cbn.png", others: 1 },
	] as any);
	const withNetworks = (await getCalendarIfDated(SEASON, schoolTid(0)))!;
	g.setWithoutSavingToDB("collegeNetworks", undefined);
	assert.deepStrictEqual(
		withNetworks.games.map((game) => game.national),
		[
			{ network: "CBN", logo: "https://example.com/cbn.png" },
			{ network: "CBN", logo: "https://example.com/cbn.png" },
		],
	);
	assert.strictEqual(
		withNetworks.games[0]!.national,
		withNetworks.games[1]!.national,
	);

	// Real Calendar off: games without dates, and no calendar, as a pro
	// team's.
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: { dated: false, days: [] },
	});
	const { date: _, ...undated } = makeGame(1, 14, 0, 1, 70, 60);
	await idb.league.put("games", undated);
	assert.strictEqual(await getCalendarIfDated(SEASON, schoolTid(0)), undefined);
});

// Alex 12-06: Kentucky's November looked empty, its event's later games
// not on its schedule (their opponents are drawn once a round is over).
// They're shown on their nights, against an opponent to be decided.
test("an early-season event's later rounds on a school's schedule, opponent TBD", async () => {
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: { dated: true, days: [] },
	} as any);
	await startCollegeTournaments(
		[
			{
				id: "event-0",
				kind: "event",
				name: "Harbor Lights Classic",
				rounds: eventRounds([0, 1, 2, 3], [30, 32]),
			},
		],
		SEASON,
	);
	await advancePostseason();
	const tbd = await eventNightsToCome(SEASON);
	for (const sid of [0, 1, 2, 3]) {
		assert.deepStrictEqual(tbd.get(schoolTid(sid)), [
			{ day: 32, name: "Harbor Lights Classic" },
		]);
	}
	const upcoming = await getUpcoming({ tid: schoolTid(0) });
	assert.deepStrictEqual(
		upcoming.map((game) => [game.gid < 0, game.teams[1]!.tid]),
		[
			[false, upcoming[0]!.teams[1]!.tid],
			[true, -1],
		],
	);
	assert.strictEqual(
		(upcoming[1]!.teams[1] as any).branding.name,
		"(Harbor Lights Classic)",
	);
	const calendar = (await getCalendarIfDated(SEASON, schoolTid(0)))!;
	const last = calendar.games.at(-1)!;
	assert.strictEqual(last.awayTid, -1);
	assert.strictEqual(last.event, "Harbor Lights Classic");
	assert.strictEqual(last.date, collegeDayDate(SEASON, 32));
});

test("from a college night to the pros' Daily Schedule: the pros' own night, none of the college night left", async () => {
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 1,
		day: 15,
		homeTid: schoolTid(8),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);
	// Two pro teams and their next game.
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
	for (const tid of [0, 1]) {
		const t = team.generate({
			tid,
			cid: 0,
			did: 0,
			region: `R${tid}`,
			name: `T${tid}`,
			abbrev: `T${tid}`,
			pop: 3,
			popRank: tid + 1,
		});
		await idb.cache.teams.put(t);
		const row: any = team.genSeasonRow(t);
		row.season = SEASON;
		await idb.cache.teamSeasons.put(row);
	}
	await idb.cache.schedule.put({ gid: 1, day: 3, homeTid: 0, awayTid: 1 });
	// (And one on the day number the college night shows as.)
	await idb.cache.schedule.put({ gid: 2, day: 15, homeTid: 1, awayTid: 0 });
	const collegeInputs = {
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
		college: true,
	};
	const college = await collegeDailySchedule(collegeInputs);
	assert.strictEqual(college.day, 15);

	// (The page's previous night kept, as a refresh of the same page does.)
	const pro: any = await (dailySchedule as any).load({
		inputs: { season: SEASON, day: undefined, cid: undefined, college: false },
		updateEvents: new Set(),
		prevInputs: collegeInputs,
		prevOutput: { day: college.day },
		conditions: {} as any,
	});
	assert.strictEqual(pro.day, 3);
	assert.isFalse(pro.college);
	assert.isUndefined(pro.schools);
	assert.isUndefined(pro.userSchoolTid);
	assert.isUndefined(pro.todayDate);
});

test("the college opener with the pros' first week still to play: not today until its date is the pros'", async () => {
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	// Real calendar: college night 8 is Oct 28, the pros' next night; the
	// opener, night 14 (Nov 3), goes with the pros' Nov 3.
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: {
			dated: true,
			days: Array.from({ length: 20 }, (_, i) =>
				i + 1 <= 8 ? 5 : i + 1 <= 14 ? 9 : 10,
			),
		},
	});
	for (const [n, night, homeSid, awaySid] of [
		[1, 14, 0, 1],
		[2, 14, 2, 3],
		[3, 15, 4, 5],
	] as const) {
		await idb.cache.schedule.put({
			gid: SEASON * 100000 + n,
			day: night,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	for (const [gid, day, date] of [
		[1, 5, "2025-10-28"],
		[2, 9, "2025-11-03"],
		[3, 10, "2025-11-04"],
	] as const) {
		await idb.cache.schedule.put({ gid, day, date, homeTid: 0, awayTid: 1 });
	}

	// The pros on Oct 28: the opener's night is the one shown, but it isn't
	// today, and the strip's today is Oct 28.
	const before = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
	});
	assert.strictEqual(before.day, 14);
	assert.isFalse(before.isToday);
	assert.strictEqual(before.todayDay, 8);
	assert.strictEqual(before.todayDate, "2025-10-28");
	assert.isFalse(await collegeGamesTonight());

	// The pros' Oct 28 played: the opener is tonight, the night after isn't.
	await idb.cache.schedule.delete(1);
	const tonight = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
	});
	assert.strictEqual(tonight.day, 14);
	assert.isTrue(tonight.isToday);
	assert.strictEqual(tonight.todayDate, collegeDayDate(SEASON, 14));
	assert.isTrue(await collegeGamesTonight());
	const next = await collegeDailySchedule({
		season: SEASON,
		day: 15,
		cid: undefined,
	});
	assert.strictEqual(next.day, 15);
	assert.isFalse(next.isToday);
});

// Alex 12-08: every page on BBGM's own code. A school's Schedule page is the
// pro view (getUpcoming, the completed list, the month calendar) and its box
// scores' arrows the pro team nav, on a school's games: in the order they're
// played, though an event's later rounds are numbered after the schedule.
test("a school's Schedule and box score arrows on the pro code, games in the order played", async () => {
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: { dated: true, days: [] },
	} as any);
	// Night 14, an event's second round on night 16 (numbered after the
	// schedule), night 20.
	await idb.league.put("games", makeGame(1, 14, 0, 1, 70, 60));
	await idb.league.put("games", makeGame(90001, 16, 0, 2, 65, 60));
	await idb.league.put("games", makeGame(2, 16, 4, 5, 65, 60));
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 30,
		day: 22,
		homeTid: schoolTid(6),
		awayTid: schoolTid(0),
		kind: "conf",
	} as CollegeScheduleGame);

	const load = async (
		inputs: Record<string, unknown>,
		updateEvents: string[],
		prevOutput: Record<string, unknown> = {},
	) =>
		(scheduleView as any).load({
			inputs,
			updateEvents: new Set(updateEvents),
			prevInputs: updateEvents.includes("firstRun") ? undefined : inputs,
			prevOutput,
			conditions: {} as any,
		});
	const inputs = { season: SEASON, tid: schoolTid(0) };
	const first = await load(inputs, ["firstRun"]);
	assert.deepStrictEqual(first.completed.map(nOf), [90001, 1]);
	// Each side's name and logo that season (the page has pro teams' by tid).
	assert.strictEqual(
		first.completed[0].teams[1].branding.abbrev,
		schools[2]!.abbrev,
	);
	// Its game to come: its conference record and Top 25 rank, the line from
	// the efficiency ratings, the opponent's best players.
	assert.deepStrictEqual(
		first.upcoming.map((game: any) => [nOf(game), game.teams[0].tid]),
		[[30, schoolTid(6)]],
	);
	const home = first.upcoming[0].teams[0];
	assert.strictEqual(home.wonConf, 0);
	assert.strictEqual(home.branding.abbrev, schools[6]!.abbrev);
	assert.isFalse(first.ties);
	assert.isFalse(first.elam);
	assert.deepStrictEqual(Object.keys(first.topPlayers.playersByTid), [
		String(schoolTid(6)),
	]);
	assert.strictEqual(first.calendar.college, true);
	assert.deepStrictEqual(
		first.calendar.games.map((game: any) => game.gid % 100000),
		[1, 90001, 30],
	);

	// Night 20 played: a game numbered before the event's round, new all the
	// same.
	await idb.cache.games.put(makeGame(3, 20, 3, 0, 70, 66));
	const after = await load(inputs, ["gameSim"], {
		completed: first.completed,
	});
	assert.deepStrictEqual(after.completed.map(nOf), [3, 90001, 1]);

	// The event game's box score: school 0's game before (night 14) and after
	// (night 20), and its night's other game.
	const gid = SEASON * 100000 + 90001;
	const box = await (gameLogView as any).load({
		inputs: { gid, season: SEASON, team: schoolTid(0), tid: schoolTid(0) },
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
	assert.deepStrictEqual(box.teamNav[schoolTid(0)], {
		prev: SEASON * 100000 + 1,
		next: SEASON * 100000 + 3,
	});
	assert.deepStrictEqual(box.teamNav[schoolTid(2)], {
		prev: undefined,
		next: undefined,
	});
	assert.deepStrictEqual(box.dayGames.map(nOf), [2, 90001]);
	// Each side of the night's games in the look its own banner has (abbrev,
	// logo, colors that season).
	const self = box.dayGames.find((game: any) => game.gid === gid);
	for (const side of self.teams) {
		const t = box.boxScore.teams.find((t: any) => t.tid === side.tid);
		assert.strictEqual(side.abbrev, t.abbrev);
		assert.strictEqual(side.imgURL, t.imgURL);
		assert.deepStrictEqual(side.colors, t.colors);
		assert.isNotEmpty(side.colors);
	}
	// And its games list: newest first.
	assert.deepStrictEqual(box.gamesList.games.map(nOf), [3, 90001, 1]);
});

// A league mate's own college game in a shared league (Alex 12-08: the
// school a device coaches or follows, watched or simmed where someone else
// is in charge of simming): only it, claimed first on the pro day tonight's
// nights go with, and stamped with that day for the fence.
test("a league mate's own college game: only it, claimed on tonight's pro day", async () => {
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: {
			dated: true,
			days: Array.from({ length: 20 }, (_, i) =>
				i + 1 <= 8 ? 5 : i + 1 <= 14 ? 9 : 10,
			),
		},
	});
	let pid = 0;
	for (const sid of [0, 1, 2, 3, 4, 5]) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			await player.develop(p, 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: SEASON };
			placeCollegePlayer(p, SEASON);
			await idb.cache.players.put(p);
		}
	}
	const gid = (n: number) => SEASON * 100000 + n;
	for (const [n, night, homeSid, awaySid] of [
		[1, 14, 0, 1],
		[2, 14, 2, 3],
		[3, 15, 4, 5],
	] as const) {
		await idb.cache.schedule.put({
			gid: gid(n),
			day: night,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	// The pros' next night is day 9 (Nov 3): college night 14 is tonight's.
	await idb.cache.schedule.put({
		gid: 2,
		day: 9,
		date: "2025-11-03",
		homeTid: 0,
		awayTid: 1,
	});
	assert.deepEqual((await collegeGidsTonight()).sort(), [gid(1), gid(2)]);

	const asked: [number, number[]][] = [];
	const fence = (grant: boolean) => async (proDay: number, gids: number[]) => {
		asked.push([proDay, gids]);
		return grant;
	};

	// Not tonight's: nothing asked, nothing played.
	assert.isUndefined(await playOwnCollegeGame(gid(3), false, fence(true)));
	assert.deepEqual(asked, []);

	// Refused by the fence: nothing played.
	assert.isUndefined(await playOwnCollegeGame(gid(1), false, fence(false)));
	assert.deepEqual(asked, [[9, [gid(1)]]]);
	assert.isUndefined(await idb.cache.games.get(gid(1)));

	// Granted: that game alone, stamped with the pro day it was claimed on.
	assert.isDefined(await playOwnCollegeGame(gid(1), false, fence(true)));
	const played: any = await idb.cache.games.get(gid(1));
	assert.isDefined(played);
	assert.strictEqual(played.fenceDay, 9);
	assert.isUndefined(await idb.cache.games.get(gid(2)));
	// The rest of the night still goes with the pro day (and its claim).
	assert.deepEqual(await collegeGidsTonight(), [gid(2)]);

	// Its row back with the result in: never played twice.
	const row = (n: number, day: number) =>
		({
			gid: gid(n),
			day,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "reg",
		}) as CollegeScheduleGame;
	await idb.cache.schedule.put(row(1, 14));
	asked.length = 0;
	assert.isUndefined(await playOwnCollegeGame(gid(1), false, fence(true)));
	assert.deepEqual(asked, []);
	assert.deepEqual(await collegeGidsTonight(), [gid(2)]);

	// A game of a night already over left behind on this device holds nobody's
	// game up tonight (Alex 2026-12-28).
	await idb.cache.schedule.put(row(4, 8));
	assert.isDefined(await playOwnCollegeGame(gid(2), false, fence(true)));
});

// As a pro day after one of its games is watched: the rest of tonight's
// games are still to play, so tonight is still today, and last night is
// yesterday (Alex 2026-12-08: after a live game, "today" opened tomorrow).
test("tonight after one of its games is watched: still today, yesterday is last night", async () => {
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeDayMaps", {
		[SEASON]: {
			dated: true,
			days: Array.from({ length: 20 }, (_, i) => i + 1),
		},
	});
	// Last night's game, and tonight's (night 14) watched one.
	await idb.league.put("games", makeGame(1, 13, 0, 1, 70, 60));
	await idb.league.put("games", makeGame(2, 14, 2, 3, 80, 61));
	for (const [n, night, homeSid, awaySid] of [
		[3, 14, 4, 5],
		[4, 15, 6, 7],
	] as const) {
		await idb.cache.schedule.put({
			gid: SEASON * 100000 + n,
			day: night,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	// The pros' day 14 still to play.
	await idb.cache.schedule.put({
		gid: 1,
		day: 14,
		date: collegeDayDate(SEASON, 14),
		homeTid: 0,
		awayTid: 1,
	});

	const load = (inputs: Record<string, unknown>) =>
		collegeDailySchedule({
			season: SEASON,
			day: undefined,
			cid: undefined,
			...inputs,
		});
	const today = await load({ today: true });
	assert.strictEqual(today.day, 14);
	assert.isTrue(today.isToday);
	const yesterday = await load({ yesterday: true });
	assert.strictEqual(yesterday.day, 13);

	// Tonight's other game played too, the pro day still to play: still
	// today, as the top bar's date is.
	await idb.cache.schedule.delete(SEASON * 100000 + 3);
	await idb.league.put("games", makeGame(3, 14, 4, 5, 66, 64));
	assert.strictEqual((await load({ today: true })).day, 14);
	assert.strictEqual((await load({ yesterday: true })).day, 13);

	// The pro day played: on to the next night.
	await idb.cache.schedule.delete(1);
	await idb.cache.schedule.put({
		gid: 2,
		day: 15,
		date: collegeDayDate(SEASON, 15),
		homeTid: 0,
		awayTid: 1,
	});
	assert.strictEqual((await load({ today: true })).day, 15);
	assert.strictEqual((await load({ yesterday: true })).day, 14);

	// A game of last night's never played: today is still the date the top
	// bar is on, and yesterday the night before it (Alex 2026-12-28: they
	// opened a day early).
	await idb.cache.schedule.put({
		gid: SEASON * 100000 + 5,
		day: 14,
		homeTid: schoolTid(8),
		awayTid: schoolTid(9),
		kind: "reg",
	} as CollegeScheduleGame);
	const next = await load({ today: true });
	assert.strictEqual(next.day, 15);
	assert.isTrue(next.isToday);
	assert.strictEqual((await load({ yesterday: true })).day, 14);
});

// A college player at a school, flagged on this device's Watch List or not.
const putSchoolPlayer = async (
	pid: number,
	sid: number,
	ovr: number,
	watch?: number,
) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.ratings.at(-1).ovr = ovr;
	p.ratings.at(-1).fuzz = 0;
	p.ratings.at(-1).season = SEASON;
	p.pid = pid;
	p.school = { sid, year0: SEASON };
	placeCollegePlayer(p, SEASON);
	if (watch !== undefined) {
		p.watch = watch;
	}
	await idb.cache.players.put(p);
};

test("Watch List only: the college night, the scores bar and the ticker as if the flagged players were all there is", async () => {
	g.setWithoutSavingToDB("userSid", 8);
	g.setWithoutSavingToDB("spectator", true);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	// Night 10: schools 0-1 (nobody flagged). Night 12: 2-3 (102 of school 2
	// flagged) and 6-4 (201 of school 6 flagged, 200 not).
	await idb.league.put(
		"games",
		makeGame(1, 10, 0, 1, 70, 60, [boxRow(100, 40), boxRow(101, 31)]),
	);
	await idb.league.put(
		"games",
		makeGame(2, 12, 2, 3, 80, 61, [boxRow(102, 6), boxRow(103, 30)]),
	);
	await idb.league.put(
		"games",
		makeGame(3, 12, 6, 4, 55, 71, [boxRow(200, 25), boxRow(201, 9)]),
	);
	// Tonight: 8-9 (nobody) and 10-6.
	for (const [gid, homeSid, awaySid] of [
		[10, 8, 9],
		[11, 10, 6],
	] as const) {
		await idb.cache.schedule.put({
			gid: SEASON * 100000 + gid,
			day: 15,
			homeTid: schoolTid(homeSid),
			awayTid: schoolTid(awaySid),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	await idb.cache.schedule.put({ gid: 1, day: 30, homeTid: 0, awayTid: 1 });
	await putSchoolPlayer(200, 6, 60);
	await putSchoolPlayer(201, 6, 50, 1);
	await putSchoolPlayer(202, 10, 70);
	await putSchoolPlayer(102, 2, 40, 2);
	// A flagged pro: not in college.
	const pro: any = player.generate(0, 25, SEASON - 4, false, 0, {
		firstName: "P",
		lastName: "Ro",
	} as any);
	pro.pid = 300;
	pro.watch = 1;
	await idb.cache.players.put(pro);

	const off = await collegeDailySchedule({
		season: SEASON,
		day: 12,
		cid: undefined,
	});
	// (Switched off: everybody's lines, the night's best first.)
	assert.strictEqual(off.hub.performers[0]?.pid, 103);

	g.setWithoutSavingToDB("collegeWatchOnly", true);
	const scope = (await collegeWatchScope())!;
	assert.deepStrictEqual([...scope.pids].sort(), [102, 201]);
	assert.deepStrictEqual(
		[...scope.tids].sort((a, b) => a - b),
		[schoolTid(2), schoolTid(6)],
	);

	// Last night: both games had a flagged player, their lines lead.
	const night = await collegeDailySchedule({
		season: SEASON,
		day: 12,
		cid: undefined,
	});
	assert.deepStrictEqual(night.completed.map(nOf).sort(), [2, 3]);
	assert.deepStrictEqual(
		night.hub.performers.map((p) => p.pid),
		[201, 102],
	);
	// Each night's count: theirs.
	assert.deepStrictEqual(
		night.nights.map((n) => [n.day, n.numGames]),
		[
			[10, 0],
			[12, 2],
			[15, 1],
		],
	);

	// Tonight: only school 6's game, and on its card his line, not the
	// school's best.
	const today = await collegeDailySchedule({
		season: SEASON,
		day: undefined,
		cid: undefined,
		today: true,
	});
	assert.deepStrictEqual(
		today.upcoming.map((game) => nOf(game)),
		[11],
	);
	assert.strictEqual(
		today.topPlayers.playersByTid?.[schoolTid(6)]?.[0]?.pid,
		201,
	);
	assert.strictEqual(today.topPlayers.playersByTid?.[schoolTid(10)]?.length, 0);

	// The ticker: their games, every line of theirs, their next night.
	const items = await tickerItemsFor(true, { fresh: true });
	assert.deepStrictEqual(
		items.flatMap((item) => (item.type === "score" ? [nOf(item)] : [])).sort(),
		[2, 3],
	);
	assert.deepStrictEqual(
		items
			.flatMap((item) => (item.type === "performance" ? [item.pid] : []))
			.sort(),
		[102, 201],
	);
	assert.deepStrictEqual(
		items.flatMap((item) => (item.type === "upcoming" ? [item.key] : [])),
		[`up-${SEASON * 100000 + 11}`],
	);

	// The scores bar: their schools' results, then their next night.
	const bar = await watchBarGames(scope);
	assert.deepStrictEqual(bar.map(nOf), [2, 3, 11]);
	assert.deepStrictEqual(
		bar.map((game) => game.barTid),
		[schoolTid(2), schoolTid(6), schoolTid(6)],
	);
});

// Alex 2026-12-28: a college night over with one of its games still to come on
// one device. (Its games are on disk only, its rows a list of their own.)
test("a connect takes played college games off the schedule", async () => {
	const gid = (n: number) => SEASON * 100000 + n;
	for (const n of [1, 2]) {
		await idb.cache.schedule.put({
			gid: gid(n),
			day: 14,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg",
		} as CollegeScheduleGame);
	}
	await idb.league.put("games", { ...makeGame(1, 14, 0, 1, 70, 60) });
	assert.strictEqual(await dropPlayedScheduleRows(), 1);
	assert.deepEqual(
		(await idb.cache.collegeSchedule()).map((row) => row.gid),
		[gid(2)],
	);
});
