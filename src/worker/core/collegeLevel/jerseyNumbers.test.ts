import * as fakeIndexedDB from "fake-indexeddb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import {
	COLLEGE_TEAM_STATS,
	type LegacySchoolSeason,
} from "../../../common/collegeTypes.ts";
import { schoolTid } from "../../../common/college.ts";
import {
	legacyRid,
	putLegacySchoolSeason,
} from "../../../test/college/schoolSeasons.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { STORES } from "../../db/Cache.ts";
import { connectLeague, idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import {
	numberSchoolRosters,
	placeCollegePlayer,
	placeCollegePlayers,
} from "./players.ts";
import { loadSchools } from "./sim.ts";

// Everyone on a school's roster wears a number, as a pro does, picked by
// BBGM's own rule (player/genJerseyNumber.ts): every college game's players
// have one, a player who joins keeps his if no teammate wears it, and
// teammates in one number are settled as BBGM's preseason settles them.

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

const school = (sid: number) => ({
	sid,
	cid: 0,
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

const schoolSeason = (sid: number): LegacySchoolSeason => ({
	rid: legacyRid(SEASON, sid),
	sid,
	season: SEASON,
	cid: 0,
	gp: 0,
	won: 0,
	lost: 0,
	wonConf: 0,
	lostConf: 0,
	wonHome: 0,
	lostHome: 0,
	wonAway: 0,
	lostAway: 0,
	pts: 0,
	oppPts: 0,
	stats: COLLEGE_TEAM_STATS.map(() => 0),
	oppStats: COLLEGE_TEAM_STATS.map(() => 0),
	overtimes: 0,
	streak: 0,
	prestige: 50,
	tourneyRoundsWon: -1,
	confTourneyRoundsWon: 0,
});

// A school's roster of n, best first by pid.
const addRoster = async (sid: number, first: number, n: number) => {
	const pids = [];
	for (let i = 0; i < n; i++) {
		const p: any = player.generate(PLAYER.COLLEGE, 19, SEASON + 2, false, 0, {
			firstName: "A",
			lastName: `B${first + i}`,
		} as any);
		p.pid = first + i;
		p.ratings.at(-1).season = SEASON;
		p.school = { sid, year0: SEASON - 1 };
		placeCollegePlayer(p, SEASON);
		p.awards = [];
		p.value = 80 - i;
		p.valueNoPot = 80 - i;
		p.rosterOrder = i;
		await idb.cache.players.put(p);
		pids.push(p.pid);
	}
	return pids;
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
	g.setWithoutSavingToDB("schoolInfoCache", [0, 1].map(school) as any);
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "East Conference", abbrev: "E", tier: 1 },
	] as any);
	await resetCache({});
	for (const sid of [0, 1]) {
		await idb.cache.schools.put(school(sid));
		await putLegacySchoolSeason(schoolSeason(sid));
	}
});

const game = (kind: string) =>
	({
		gid: 1e7 + 1,
		day: 1,
		kind,
		homeTid: schoolTid(0),
		awayTid: schoolTid(1),
	}) as any;

const numbersOf = async (sid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", schoolTid(sid))).map(
		(p) => p.jerseyNumber,
	);

const assertAllDifferent = (numbers: (string | undefined)[]) => {
	for (const number of numbers) {
		assert.isString(number);
	}
	assert.strictEqual(new Set(numbers).size, numbers.length);
};

test("a college game's players all wear numbers, none twice on a team", async () => {
	await addRoster(0, 100, 13);
	await addRoster(1, 200, 13);
	const loaded = await loadSchools([game("reg")]);
	for (const sid of [0, 1]) {
		const numbers = (loaded.get(sid) as any).player.map(
			(p: any) => p.jerseyNumber,
		);
		assertAllDifferent(numbers);
		assert.deepEqual(numbers.toSorted(), (await numbersOf(sid)).toSorted());
	}
});

test("one who joins keeps his number if no teammate wears it, else picks another; the roster keeps theirs", async () => {
	await addRoster(0, 100, 13);
	await numberSchoolRosters();
	const before = await numbersOf(0);
	assertAllDifferent(before);

	// Two transfers: one in a number nobody wears, one in a taken one.
	const free = ["0", "00", "1", "2", "3", "4", "5", "10", "11", "12", "13"]
		.concat(Array.from({ length: 90 }, (_, i) => String(i + 14)))
		.find((number) => !before.includes(number))!;
	const [newcomer1, newcomer2] = await addRoster(1, 300, 2);
	for (const [pid, number] of [
		[newcomer1!, free],
		[newcomer2!, before[0]!],
	] as const) {
		const p = (await idb.cache.players.get(pid))!;
		p.jerseyNumber = number;
		p.school = { ...p.school!, sid: 0 };
		p.tid = PLAYER.COLLEGE;
		placeCollegePlayer(p, SEASON);
		await idb.cache.players.put(p);
	}
	await placeCollegePlayers();

	const after = await numbersOf(0);
	assertAllDifferent(after);
	assert.strictEqual(
		(await idb.cache.players.get(newcomer1!))!.jerseyNumber,
		free,
	);
	assert.notStrictEqual(
		(await idb.cache.players.get(newcomer2!))!.jerseyNumber,
		before[0],
	);
	// (Everyone already there kept his.)
	for (const number of before) {
		assert.include(after, number);
	}
});

test("teammates in one number: the better career keeps it, as BBGM's preseason has it", async () => {
	const [best, , worse] = await addRoster(0, 100, 13);
	await numberSchoolRosters();
	const pBest = (await idb.cache.players.get(best!))!;
	const pWorse = (await idb.cache.players.get(worse!))!;
	pBest.ratings.at(-1)!.ovr = 70;
	pWorse.ratings.at(-1)!.ovr = 40;
	pWorse.jerseyNumber = pBest.jerseyNumber;
	await idb.cache.players.put(pWorse);
	const kept = pBest.jerseyNumber;
	await numberSchoolRosters([schoolTid(0)]);
	assert.strictEqual((await idb.cache.players.get(best!))!.jerseyNumber, kept);
	assert.notStrictEqual(
		(await idb.cache.players.get(worse!))!.jerseyNumber,
		kept,
	);
	assertAllDifferent(await numbersOf(0));
});

test("a player numbered mid-season has it on his line for the season at his school, a postseason line too", async () => {
	const [pid1, pid2] = await addRoster(0, 100, 13);
	for (const [pid, playoffs] of [
		[pid1!, false],
		[pid2!, true],
	] as const) {
		const p = (await idb.cache.players.get(pid))!;
		player.addStatsRow(p, SEASON, playoffs);
		assert.isUndefined(p.stats.at(-1)!.jerseyNumber);
		await idb.cache.players.put(p);
	}
	await numberSchoolRosters();
	for (const pid of [pid1!, pid2!]) {
		const p = (await idb.cache.players.get(pid))!;
		assert.isString(p.jerseyNumber);
		assert.strictEqual(p.stats.at(-1)!.jerseyNumber, p.jerseyNumber);
	}
});
