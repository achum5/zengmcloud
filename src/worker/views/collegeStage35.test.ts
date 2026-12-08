import { placeCollegePlayer } from "../core/collegeLevel/players.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../test/college/schoolSeasons.ts";
import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PHASE, PLAYER } from "../../common/constants.ts";
import {
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { STORES } from "../db/Cache.ts";
import { connectLeague, idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { player } from "../core/index.ts";
import { startCollegeSeason } from "../core/collegeLevel/season.ts";
import { schoolTid } from "../../common/college.ts";
import { playerCollege } from "./player.ts";

// College stage 35: a college player's NIL by season on his page, as a pro's
// Salaries.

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
	// (A hometown, for the high school the season's start gives him.)
	p.born.loc ??= "Texas, USA";
	p.ratings.at(-1).season = SEASON;
	p.school = { sid, year0, ...extra };
	placeCollegePlayer(p, SEASON);
	p.awards = [];
	await idb.cache.players.put(p);
	return p;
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
	// (NIL already on the real-money model: no repricing, nilReprice.ts.)
	g.setWithoutSavingToDB("collegeNilModel", 2);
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

test("the season's start keeps each player's NIL for the season", async () => {
	const paid = await addPlayer(1, 0, SEASON - 1, {
		nil: 120,
		paid: [{ season: SEASON - 1, sid: 2, nil: 40 }],
	});
	await addPlayer(2, 1, SEASON - 2);
	await addPlayer(3, 1, SEASON + 1, { nil: 300 });
	await addPlayer(4, 1, SEASON - 4, { nil: 50, exit: "graduated" });
	await startCollegeSeason();

	const p1 = await idb.cache.players.get(paid.pid);
	assert.deepStrictEqual(p1!.school!.paid, [
		{ season: SEASON - 1, sid: 2, nil: 40 },
		{ season: SEASON, sid: 0, nil: 120 },
	]);
	// A walk-on's season counts, at nothing.
	assert.deepStrictEqual((await idb.cache.players.get(2))!.school!.paid, [
		{ season: SEASON, sid: 1, nil: 0 },
	]);
	// Not yet in school, or gone.
	assert.strictEqual((await idb.cache.players.get(3))!.school!.paid, undefined);
	assert.strictEqual((await idb.cache.players.get(4))!.school!.paid, undefined);

	// A second start in the same season doesn't add a row.
	await startCollegeSeason();
	assert.strictEqual(
		(await idb.cache.players.get(paid.pid))!.school!.paid!.length,
		2,
	);

	// A deal changed since the row was written (at the preseason): the row
	// follows it.
	p1!.school!.nil = 150;
	await idb.cache.players.put(p1!);
	await startCollegeSeason();
	assert.deepStrictEqual(
		(await idb.cache.players.get(paid.pid))!.school!.paid,
		[
			{ season: SEASON - 1, sid: 2, nil: 40 },
			{ season: SEASON, sid: 0, nil: 150 },
		],
	);
});

const nilOf = async (pid: number) => {
	const p = await idb.cache.players.get(pid);
	return (await playerCollege(p!))!.nil.map((row) => [
		row.season,
		row.tid,
		row.abbrev,
		row.amount,
		row.type,
	]);
};

test("his page lists each season's NIL, this season's and next's", async () => {
	await addPlayer(1, 0, SEASON - 1, {
		nil: 150,
		paid: [
			{ season: SEASON - 1, sid: 2, nil: 40 },
			{ season: SEASON, sid: 0, nil: 100 },
		],
	});
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	assert.deepStrictEqual(await nilOf(1), [
		[SEASON - 1, schoolTid(2), "S2", 40, "past"],
		[SEASON, schoolTid(0), "S0", 100, "current"],
	]);

	// The stay-or-leave screen is open: nothing agreed yet.
	g.setWithoutSavingToDB("phase", PHASE.DRAFT);
	g.setWithoutSavingToDB("collegeStayOpen", SEASON);
	assert.strictEqual((await nilOf(1)).length, 2);

	// He's agreed to come back.
	g.setWithoutSavingToDB("collegeStayOpen", undefined);
	assert.deepStrictEqual((await nilOf(1)).at(-1), [
		SEASON + 1,
		schoolTid(0),
		"S0",
		150,
		"future",
	]);

	// In the portal: no next season at his school.
	const p = await idb.cache.players.get(1);
	p!.recruit = { transfer: { fromSid: 0 } } as any;
	await idb.cache.players.put(p!);
	assert.strictEqual((await nilOf(1)).length, 2);
});

test("a recruit's first deal, and this season's before it starts", async () => {
	g.setWithoutSavingToDB("phase", PHASE.PRESEASON);
	await addPlayer(1, 3, SEASON + 1, { nil: 300 });
	assert.deepStrictEqual(await nilOf(1), [
		[SEASON + 1, schoolTid(3), "S3", 300, "future"],
	]);
	await addPlayer(2, 1, SEASON - 1, { nil: 80 });
	assert.deepStrictEqual(await nilOf(2), [
		[SEASON, schoolTid(1), "S1", 80, "current"],
	]);

	// Gone to the pros: what college paid stays on his page.
	await addPlayer(3, 1, SEASON - 3, {
		nil: 90,
		exit: "draft",
		paid: [{ season: SEASON - 1, sid: 1, nil: 90 }],
	});
	const p = await idb.cache.players.get(3);
	p!.tid = 0;
	await idb.cache.players.put(p!);
	assert.deepStrictEqual(await nilOf(3), [
		[SEASON - 1, schoolTid(1), "S1", 90, "past"],
	]);
});
