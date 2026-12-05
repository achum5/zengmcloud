import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
	putLegacySchoolSeasonInDb,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { putCollegeLine } from "../../test/college/collegeLines.ts";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../common/constants.ts";
import {
	COLLEGE_BOX_STATS,
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";

import { schoolTid } from "../../common/college.ts";
import gmHistory from "./gmHistory.ts";
import exportPlayers from "./exportPlayers.ts";
import { league } from "../core/index.ts";
import { getUserSidHistory } from "../core/collegeLevel/userSidHistory.ts";

// College stage 33: GM History on the college side (Coach History, the
// schools this device's user coached) and Import/Export Players on the
// college side (the season's college players, their school as the team).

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

const addPlayer = async (
	pid: number,
	sid: number,
	year0 = SEASON - 1,
	extra: Record<string, unknown> = {},
) => {
	const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
		firstName: "A",
		lastName: `B${pid}`,
	} as any);
	p.pid = pid;
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0, ...extra };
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

const load = (view: any, inputs: Record<string, unknown>) =>
	view.load({
		inputs,
		updateEvents: new Set(["firstRun"]),
		prevInputs: undefined,
		prevOutput: {},
		conditions: {} as any,
	});

// Two players at S1 and S2 this season, the one at S2 watched.
const addTwo = async () => {
	await addPlayer(1, 1);
	await addLine(1, 1, 20, { pts: 20 });
	const watched = await addPlayer(2, 2);
	watched.watch = 1;
	await idb.cache.players.put(watched);
	await addLine(2, 2, 20, { pts: 12 });
};

test("Coach History lists the user's seasons at each school, newest run first", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 3);
	g.setWithoutSavingToDB("userSid", 2);
	g.setWithoutSavingToDB("userSidHistory", [
		{ start: SEASON - 2, sid: 1 },
		{ start: SEASON, sid: 2 },
	]);
	await putLegacySchoolSeasonInDb(schoolSeason(1, 20, 10, SEASON - 2));
	await putLegacySchoolSeasonInDb(schoolSeason(1, 25, 5, SEASON - 1, 6));
	// (Seasons at school 1 after he left aren't his.)
	await putLegacySchoolSeasonInDb(schoolSeason(1, 9, 9, SEASON - 3));

	// Played for him at school 1 two years; one played for school 1 only
	// before him; one at school 2 now.
	await addPlayer(1, 1, SEASON - 3);
	await addLine(1, 1, 30, { pts: 10 }, SEASON - 2);
	await addLine(1, 1, 30, { pts: 20 }, SEASON - 1);
	await addLine(1, 1, 30, { pts: 30 });
	await addPlayer(2, 1, SEASON - 4);
	await addLine(2, 1, 30, { pts: 15 }, SEASON - 3);
	await addPlayer(3, 2);
	await addLine(3, 2, 20, { pts: 8 });

	const data = await load(gmHistory, { college: true });
	assert.isTrue(data.college);
	assert.strictEqual(data.tid, schoolTid(2));
	assert.deepStrictEqual(
		data.teamHistories.map((run: any) =>
			run.history.map((row: any) => [row.season, row.abbrev]),
		),
		[
			[[SEASON, "S2"]],
			[
				[SEASON - 1, "S1"],
				[SEASON - 2, "S1"],
			],
		],
	);
	assert.strictEqual(data.totalWon, 20 + 25 + 20);
	assert.strictEqual(data.totalLost, 10 + 5 + 10);
	assert.strictEqual(data.championships, 1);
	assert.strictEqual(data.history[1].roundsWonText, "national champions");

	const byPid = new Map(data.players.map((p: any) => [p.pid, p]));
	assert.deepStrictEqual([...byPid.keys()].sort(), [1, 3]);
	// Only his two seasons with him (the 30-point one was at school 1 this
	// season, after the user left).
	const p1: any = byPid.get(1);
	assert.strictEqual(p1.careerStats.gp, 60);
	assert.closeTo(p1.careerStats.pts, 15, 1e-9);
	assert.strictEqual(p1.numRings, 1);
	// On the user's school now: marked as on his team.
	assert.strictEqual((byPid.get(3) as any).tid, schoolTid(2));
	assert.notStrictEqual(p1.tid, schoolTid(2));
});

test("Coach History for a user who never coached a school says so", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 3);
	g.setWithoutSavingToDB("userSid", undefined);
	g.setWithoutSavingToDB("userSidHistory", undefined);
	const data = await load(gmHistory, { college: true });
	assert.strictEqual(data.errorMessage, "You haven't coached a school.");
});

test("Export Players lists college players on the college side, pros on the pro side", async () => {
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON - 3);
	await addTwo();
	// Left for the draft: a pro prospect now.
	await addPlayer(5, 3, SEASON - 3, { exit: "draft" });
	const prospect: any = await idb.cache.players.get(5);
	prospect.tid = PLAYER.UNDRAFTED;
	await idb.cache.players.put(prospect);
	// A high school recruit (no school yet).
	const recruit: any = player.generate(
		PLAYER.COLLEGE,
		17,
		SEASON + 3,
		false,
		0,
		{
			firstName: "H",
			lastName: "S",
		} as any,
	);
	recruit.pid = 8;
	recruit.ratings.at(-1).season = SEASON;
	await idb.cache.players.put(recruit);
	// A pro.
	const pro: any = player.generate(0, 25, SEASON - 5, false, 0, {
		firstName: "P",
		lastName: "Pro",
	} as any);
	pro.pid = 9;
	pro.ratings.at(-1).season = SEASON;
	await idb.cache.players.put(pro);

	const college = await load(exportPlayers, { college: true, season: SEASON });
	assert.isTrue(college.college);
	assert.deepStrictEqual(
		college.players.map((p: any) => [p.pid, p.abbrev, p.tid]).sort(),
		[
			[1, "S1", schoolTid(1)],
			[2, "S2", schoolTid(2)],
		],
	);

	const pros = await load(exportPlayers, { college: false, season: SEASON });
	assert.isFalse(pros.college);
	assert.deepStrictEqual(pros.players.map((p: any) => p.pid).sort(), [5, 9]);
});

test("the schools a user coached are kept as a plain list, and a mangled one is read back whole", async () => {
	// Stored the way it was before stage 33: a later switch wrapped as a
	// setting that changes by season, after the first row.
	g.setWithoutSavingToDB("userSidHistory", [
		{ start: SEASON - 3, sid: 1 },
		{ start: SEASON - 1, value: [{ start: SEASON - 1, sid: 2 }] },
	] as any);
	assert.deepStrictEqual(getUserSidHistory(), [
		{ start: SEASON - 3, sid: 1 },
		{ start: SEASON - 1, sid: 2 },
	]);

	// A switch now stores the list as it is.
	g.setWithoutSavingToDB("userSidHistory", [{ start: SEASON - 3, sid: 1 }]);
	assert.deepStrictEqual(g.get("userSidHistory"), [
		{ start: SEASON - 3, sid: 1 },
	]);
	await league.setGameAttributes({
		userSidHistory: [...getUserSidHistory(), { start: SEASON, sid: 3 }],
	});
	assert.deepStrictEqual(g.getRaw("userSidHistory"), [
		{ start: SEASON - 3, sid: 1 },
		{ start: SEASON, sid: 3 },
	]);
	assert.deepStrictEqual(
		getUserSidHistory().map((row) => row.sid),
		[1, 3],
	);
});
