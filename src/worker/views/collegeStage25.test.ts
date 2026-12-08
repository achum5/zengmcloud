import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { schoolTid } from "../../common/college.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type CollegeGame,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import playerStatsView from "./playerStats.ts";

// The pro Player Stats page on the college level.
const collegePlayerStats = async ({
	season,
	statType,
	tid,
}: {
	season: number | "career" | "all";
	statType: string;
	tid: number | undefined;
}) =>
	(await playerStatsView.load({
		inputs: {
			college: true,
			team: tid ?? "all",
			season,
			statType: statType as any,
			playoffs: "regularSeason",
			seriesRound: undefined,
		},
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	}))!;
import playerGameLog from "./playerGameLog.ts";
import playerView, { getPlayer } from "./player.ts";
import frivolitiesTeamSeasons from "./frivolitiesTeamSeasons.ts";
import { keepSchoolSeasonEnd } from "../core/collegeLevel/schoolSeasonEnd.ts";
import rosterContinuity from "./rosterContinuity.ts";

// The pro views, on the college side.
const runView = async (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});
const collegeTeamSeasons = async (type: string): Promise<any> =>
	runView(frivolitiesTeamSeasons, { type, college: true });
const collegeRosterContinuity = async (cid: number): Promise<any> =>
	runView(rosterContinuity, { college: true, cid });

// College stage 25: Career Totals, a player's college Game Log, and the
// Frivolities team lists + Roster Continuity for schools.

const SEASON = 2030;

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

const cidOf = (sid: number) => (sid < 2 ? 0 : 1);

const school = (sid: number) => ({
	sid,
	cid: cidOf(sid),
	region: `Region${sid}`,
	name: `Name${sid}`,
	abbrev: `S${sid}`,
	colors: ["#000000", "#ffffff", "#000000"] as [string, string, string],
	state: "NY",
	prestige: 50,
	facilities: 50,
	pop: 1.5,
	stadiumCapacity: 10000,
});

const schoolSeason = (
	sid: number,
	won: number,
	lost: number,
	season = SEASON,
	tourneyRoundsWon = -1,
): LegacySchoolSeason => ({
	rid: legacyRid(season, sid),
	sid,
	season,
	cid: cidOf(sid),
	gp: won + lost,
	won,
	lost,
	wonConf: won,
	lostConf: lost,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 70 * (won + lost),
	oppPts: 65 * (won + lost),
	stats: COLLEGE_TEAM_STATS.map(
		(key) => (key === "pts" ? 70 : 10) * (won + lost),
	),
	oppStats: COLLEGE_TEAM_STATS.map(
		(key) => (key === "pts" ? 65 : 10) * (won + lost),
	),
	overtimes: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon,
	confTourneyRoundsWon: 0,
});

type Line = Partial<Record<(typeof COLLEGE_BOX_STATS)[number], number>>;

const addPlayer = async (pid: number, sid: number, year0 = SEASON - 1) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	// A ratings row a college season, as college players have.
	for (let season = SEASON - 1; season >= year0; season--) {
		p.ratings.unshift({ ...p.ratings[0], season });
	}
	p.school = { sid, year0 };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	return p;
};

// A season of gp games of `perGame`: this season's in the cache, earlier
// ones in the database.
const addLine = async (
	pid: number,
	sid: number,
	gp: number,
	perGame: Line,
	season = SEASON,
) => {
	const line: Line = { min: 30, gs: 1, fg: 4, fga: 9, ...perGame };
	const values: Record<string, number> = { gp };
	for (const key of COLLEGE_BOX_STATS) {
		values[key] = (line[key] ?? 0) * gp;
	}
	await putCollegeLine({ pid, sid, season, values });
};

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("startingSeason", SEASON - 7);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1, 2, 3].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
		{ cid: 1, name: "West Conference", abbrev: "W", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1, 2, 3]) {
		await idb.cache.schools.put(school(sid));
	}
	await putLegacySchoolSeason(schoolSeason(0, 28, 2, SEASON, 6));
	await putLegacySchoolSeason(schoolSeason(1, 15, 15, SEASON, 5));
	await putLegacySchoolSeason(schoolSeason(2, 20, 10));
	await putLegacySchoolSeason(schoolSeason(3, 5, 25));
});

const addSeason = async () => {
	for (let pid = 1; pid <= 14; pid++) {
		await addPlayer(pid, pid % 4);
		await addLine(pid, pid % 4, 30, {
			pts: 30 - pid,
			drb: 5,
			ast: 3,
			fg: 9,
			fga: 16,
		});
	}
};

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

const boxRow = (
	pid: number,
	line: Partial<Record<(typeof COLLEGE_BOX_STATS)[number], number>>,
): (number | string)[] => [
	pid,
	`P${pid}`,
	"G",
	...COLLEGE_BOX_STATS.map((key) => line[key] ?? (key === "min" ? 30 : 0)),
];

const gameLegacy = (kind: CollegeGame["kind"]): LegacyCollegeGame => ({
	gid: 10_000_001,
	season: SEASON,
	day: 5,
	kind,
	overtimes: 1,
	teams: [
		{
			sid: 0,
			pts: 80,
			ptsQtrs: [40, 30, 10],
			stats: [],
			players: [
				// A triple double.
				boxRow(1, { pts: 12, drb: 10, ast: 10 }),
				// 46 points: 50 scaled to a 40 minute game.
				boxRow(2, { pts: 46 }),
				// 45: not quite.
				boxRow(3, { pts: 45 }),
			],
		},
		{
			sid: 1,
			pts: 75,
			ptsQtrs: [35, 30, 10],
			stats: [],
			players: [boxRow(4, { pts: 9, drb: 10, ast: 10, stl: 10 })],
		},
	],
	won: { sid: 0, pts: 80 },
	lost: { sid: 1, pts: 75 },
});
const game = (...args: Parameters<typeof gameLegacy>) =>
	proGameOfLegacy(gameLegacy(...args));

test("Career Totals: college lines summed, his last school as his team", async () => {
	await addPlayer(1, 2);
	await addLine(1, 0, 30, { pts: 10 }, SEASON - 1);
	await addLine(1, 2, 20, { pts: 20 });
	await addPlayer(2, 3);
	await addLine(2, 3, 25, { pts: 5 });

	const out = await collegePlayerStats({
		season: "career",
		statType: "totals",
		tid: undefined,
	});
	assert.strictEqual(out.season, "career");
	const p1 = out.players.find((p) => p.pid === 1)!;
	assert.strictEqual(p1.stats.gp, 50);
	assert.strictEqual(p1.stats.pts, 30 * 10 + 20 * 20);
	assert.strictEqual(p1.abbrev, "S2");
	assert.strictEqual(p1.tid, schoolTid(2));
	assert.strictEqual(p1.experience, 2);

	// One school: only his lines there.
	const atS0 = await collegePlayerStats({
		season: "career",
		statType: "totals",
		tid: schoolTid(0),
	});
	assert.deepEqual(
		atS0.players.map((p) => [p.pid, p.stats.pts]),
		[[1, 300]],
	);

	// Every season: a row a season.
	const all = await collegePlayerStats({
		season: "all",
		statType: "perGame",
		tid: undefined,
	});
	assert.deepEqual(
		all.players
			.filter((p) => p.pid === 1)
			.map((p) => [p.stats.season, p.stats.pts]),
		[
			[SEASON - 1, 10],
			[SEASON, 20],
		],
	);
});

test("Game Log: the pro one, on his college games", async () => {
	await addPlayer(2, 0);
	await addLine(2, 0, 2, { pts: 30 });
	// (Each side's record after the game, as a pro game keeps it.)
	const reg = game("reg");
	reg.teams[0].won = 1;
	reg.teams[0].lost = 0;
	await idb.cache.games.put(reg);
	const ncaa = gameLegacy("ncaa");
	await idb.cache.games.put(
		proGameOfLegacy({
			...ncaa,
			gid: 10_000_002,
			day: 9,
			overtimes: 0,
			won: { sid: 1, pts: 90 },
			lost: { sid: 0, pts: 80 },
			teams: [
				{ ...ncaa.teams[0], pts: 80, won: 1, lost: 1 },
				{ ...ncaa.teams[1], pts: 90 },
			],
		}),
	);

	// The pro Game Log, on his college games. (No pro teams here for his mood
	// at the top of the page.)
	vi.spyOn(player, "moodInfos").mockResolvedValue(undefined as any);
	const gameLog = async (season: number) =>
		(await load(playerGameLog, { pid: 2, season, college: true })).gameLog;
	// (His seasons: his college career's, as a pro's are his pro ones.)
	const page = await load(playerGameLog, {
		pid: 2,
		season: SEASON,
		college: true,
	});
	assert.deepEqual(page.seasonsWithStats, [SEASON]);
	assert.strictEqual(page.otherSideSeason, undefined);
	const log = await gameLog(SEASON);
	assert.strictEqual(log.length, 2);
	assert.strictEqual(log[0]!.result, "W 80-75 (OT)");
	assert.strictEqual(log[0]!.stats.pts, 46);
	assert.strictEqual(log[0]!.oppTid, schoolTid(1));
	assert.deepEqual(
		[log[0]!.won, log[0]!.lost, !!log[0]!.playoffs],
		[1, 0, false],
	);
	assert.strictEqual(log[1]!.result, "L 80-90");
	// (A college postseason game is one game, no series: the school's record
	// after it.)
	assert.deepEqual([log[1]!.won, log[1]!.lost, log[1]!.playoffs], [1, 1, true]);

	// Not a season he played: nothing.
	assert.deepEqual(await gameLog(SEASON - 1), []);
});

test("Player page: his college career is the pro page's player on his college lines", async () => {
	// Two schools: a transfer.
	await addPlayer(1, 2, SEASON - 1);
	await addLine(1, 0, 30, { pts: 10 }, SEASON - 1);
	await addLine(1, 2, 20, { pts: 20 });
	vi.spyOn(player, "moodInfos").mockResolvedValue(undefined as any);

	const page = await load(playerView, { pid: 1, level: "college" });
	// (No pro career.)
	assert.deepEqual(page.player.stats, []);
	const career = page.collegeCareer!;
	const regularSeason = career.stats.filter((row: any) => !row.playoffs);
	assert.deepEqual(
		regularSeason.map((row: any) => [row.season, row.tid, row.pts]),
		[
			[SEASON - 1, schoolTid(0), 10],
			[SEASON, schoolTid(2), 20],
		],
	);
	assert.strictEqual(career.careerStats.gp, 50);
	assert.strictEqual(career.careerStats.pts, 14);
	// Ratings rows: the school each season, as a pro's team.
	assert.deepEqual(
		career.ratings.map((r: any) => [r.season, r.tid]),
		[
			[SEASON - 1, schoolTid(0)],
			[SEASON, schoolTid(2)],
		],
	);

	// A school's subtotal and picked seasons, as the pro page's team rows.
	const pRaw = (await idb.cache.players.get(1))!;
	const atSchool0 = await getPlayer(
		pRaw,
		undefined,
		schoolTid(0),
		undefined,
		"college",
	);
	assert.strictEqual(atSchool0!.careerStats.pts, 10);
	const picked = await getPlayer(
		pRaw,
		undefined,
		undefined,
		[SEASON],
		"college",
	);
	assert.strictEqual(picked!.careerStats.pts, 20);
	// (The pro level: nothing.)
	const pro = await getPlayer(pRaw);
	assert.strictEqual(pro!.careerStats.gp, 0);
});

// A high schooler committed to a school when college arrived waits at the
// college level (collegeLevel/setup.ts convertMadeUpClasses): his page is
// his college profile (Alex, 2026-12-08: Trip Lee, Draft Scouting's 2028
// list, opened as a "Draft Prospect").
test("Player page: a high schooler committed to a school is a college player", async () => {
	const p: any = player.generate(PLAYER.COLLEGE, 17, SEASON + 2, false, 0, {
		firstName: "Trip",
		lastName: "Lee",
	} as any);
	p.pid = 5;
	p.school = { sid: 3, year0: SEASON + 2, stars: 5 };
	p.draft.year = SEASON + 6;
	p.awards = [];
	await idb.cache.players.put(p);
	vi.spyOn(player, "moodInfos").mockResolvedValue(undefined as any);

	const page = await load(playerView, { pid: 5 });
	const current = page.college?.current;
	assert.strictEqual(current?.sid, 3);
	assert.strictEqual(current?.classLabel, "HS");
	assert.strictEqual(current?.stars, 5);
	assert.notStrictEqual(page.teamName, "Draft Prospect");
	// (No "Draft Class" menu of his draft year's class.)
	assert.isUndefined(page.customMenu);

	// One who left school for the draft is a draft prospect.
	p.tid = PLAYER.UNDRAFTED;
	p.school.exit = "draft";
	await idb.cache.players.put(p);
	const declared = await load(playerView, { pid: 5 });
	assert.isUndefined(declared.college?.current);
	assert.strictEqual(declared.teamName, "Draft Prospect");
});

test("Frivolities: school seasons ranked as the pros' team lists", async () => {
	// The season isn't over till the tournament is.
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	assert.strictEqual((await collegeTeamSeasons("best")).teamSeasons.length, 0);

	g.setWithoutSavingToDB("phase", PHASE.DRAFT);
	const best = await collegeTeamSeasons("best");
	assert.deepEqual(
		best.teamSeasons.map((ts: any) => ts.abbrev),
		["S0", "S2", "S1", "S3"],
	);
	assert.strictEqual(
		best.teamSeasons[0]!.most.roundsWonText,
		"National champions",
	);

	const champ = await collegeTeamSeasons("worst_champ");
	assert.deepEqual(
		champ.teamSeasons.map((ts: any) => ts.abbrev),
		["S0"],
	);
	const finals = await collegeTeamSeasons("worst_finals");
	assert.deepEqual(
		finals.teamSeasons.map((ts: any) => ts.abbrev),
		["S1", "S0"],
	);
	const nonTourney = await collegeTeamSeasons("best_non_playoff");
	assert.deepEqual(
		nonTourney.teamSeasons.map((ts: any) => ts.abbrev),
		["S2", "S3"],
	);

	// The champion's minutes-weighted age, kept on its row when the season
	// ends, as a pro team's.
	await addSeason();
	await keepSchoolSeasonEnd(SEASON);
	const old = await collegeTeamSeasons("old_champ");
	assert.strictEqual(old.teamSeasons.length, 1);
	assert.isAbove(old.teamSeasons[0]!.most.avgAge!, 15);
});

test("Roster Continuity: a conference's schools, minutes kept from last season", async () => {
	// S0: one man back (30 min a game) and one new (10); S1: no one back.
	for (const [pid, sid] of [
		[1, 0],
		[2, 0],
		[3, 1],
		[4, 1],
	] as const) {
		await addPlayer(pid, sid, SEASON - 1);
	}
	await addLine(1, 0, 30, { min: 30 }, SEASON - 1);
	await addLine(1, 0, 30, { min: 30 });
	await addLine(2, 0, 30, { min: 10 });
	await addLine(3, 1, 30, { min: 20 }, SEASON - 1);
	await addLine(4, 1, 30, { min: 20 });
	// (Both schools played last season too.)
	await putLegacySchoolSeason(schoolSeason(0, 20, 10, SEASON - 1));
	await putLegacySchoolSeason(schoolSeason(1, 20, 10, SEASON - 1));

	const out = await collegeRosterContinuity(0);
	assert.strictEqual(out.cid, 0);
	assert.deepEqual(out.abbrevs, ["S0", "S1"]);
	// Newest season first; seasons before SEASON - 1 had no schools.
	assert.deepEqual(out.seasons[0], [0.75, 0]);
	assert.deepEqual(
		out.confs.map((conf: any) => conf.cid),
		[0, 1],
	);

	// An unknown conference: the first one.
	assert.strictEqual((await collegeRosterContinuity(9)).cid, 0);
});
