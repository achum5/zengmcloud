import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test, vi } from "vitest";
import { SCHOOL_TID_OFFSET, schoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import {
	collegeLevelPlayers,
	placeCollegePlayers,
} from "../core/collegeLevel/players.ts";
import { upgradeLegacySnapshotStores } from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { changeTracker } from "./changeTracker.ts";
import { connectLeague, idb } from "./index.ts";

// College players on a school's roster are saved under its tid (league
// database version 100), as a pro under his team's; the rest of the college
// level (recruits, signees not enrolled yet, transfers in the portal) is
// PLAYER.COLLEGE. Pro reads of the cache never see school tids.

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

beforeEach(async () => {
	const tx = idb.league.transaction(STORES, "readwrite");
	for (const store of STORES) {
		await tx.objectStore(store).clear();
	}
	await tx.done;
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	await resetCache({});
});

// Everyone an older build kept at PLAYER.COLLEGE, and two who aren't at
// the college level.
const oldPlayers = () => [
	// On school 3's roster, a junior.
	{ pid: 1, tid: PLAYER.COLLEGE, school: { sid: 3, year0: SEASON - 2 } },
	// Signed by school 3 for next season.
	{ pid: 2, tid: PLAYER.COLLEGE, school: { sid: 3, year0: SEASON + 1 } },
	// A high school senior being recruited.
	{ pid: 3, tid: PLAYER.COLLEGE, recruit: { season: SEASON } },
	// A transfer in the portal, out of school 5.
	{
		pid: 4,
		tid: PLAYER.COLLEGE,
		school: { sid: 5, year0: SEASON - 1 },
		recruit: { season: SEASON, transfer: { fromSid: 5 } },
	},
	// Left school 3 for the draft.
	{
		pid: 5,
		tid: PLAYER.UNDRAFTED,
		school: { sid: 3, year0: SEASON - 3, exit: "draft" },
	},
	// A pro.
	{ pid: 6, tid: 4 },
];

const expected = new Map([
	[1, schoolTid(3)],
	[2, PLAYER.COLLEGE],
	[3, PLAYER.COLLEGE],
	[4, PLAYER.COLLEGE],
	[5, PLAYER.UNDRAFTED],
	[6, 4],
]);

test("version 100 saves school players under their school's tid; checkpoints too", async () => {
	const lid = 100;
	const old = await openDB(`league${lid}`, 99, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			const players = db.createObjectStore("players", {
				keyPath: "pid",
				autoIncrement: true,
			});
			players.createIndex("tid", "tid");
		},
	});
	await old.put("gameAttributes", { key: "season", value: SEASON });
	for (const p of oldPlayers()) {
		await old.put("players", p as any);
	}
	old.close();

	const db = await connectLeague(lid);
	for (const p of (await db.getAll("players")) as any[]) {
		assert.strictEqual(p.tid, expected.get(p.pid), `pid ${p.pid}`);
	}
	db.close();

	const stores: Record<string, unknown[]> = {
		gameAttributes: [{ key: "season", value: SEASON }],
		players: oldPlayers(),
	};
	upgradeLegacySnapshotStores(stores);
	for (const p of stores.players as any[]) {
		assert.strictEqual(p.tid, expected.get(p.pid), `pid ${p.pid}`);
	}
});

const cachePlayer = (pid: number, tid: number, extra: object = {}) =>
	({
		pid,
		tid,
		draft: { year: SEASON + 1 },
		retiredYear: Infinity,
		stats: [],
		statsTids: [],
		awards: [],
		relatives: [],
		ratings: [{ season: SEASON }],
		...extra,
	}) as any;

test("pro reads of the cache leave schools' players out; a school's tid is its roster", async () => {
	await resetCache({
		players: [
			cachePlayer(1, 0),
			cachePlayer(2, PLAYER.FREE_AGENT),
			cachePlayer(3, schoolTid(3), { school: { sid: 3, year0: SEASON } }),
			cachePlayer(4, schoolTid(7), { school: { sid: 7, year0: SEASON } }),
			cachePlayer(5, PLAYER.COLLEGE, { recruit: { season: SEASON } }),
		],
	});
	const pids = (players: { pid: number }[]) =>
		players.map((p) => p.pid).sort((a, b) => a - b);

	assert.deepStrictEqual(pids(await idb.cache.players.getAll()), [1, 2, 5]);
	assert.deepStrictEqual(
		pids(await idb.cache.players.indexGetAll("playersByTid", [0, Infinity])),
		[1],
	);
	assert.deepStrictEqual(
		pids(
			await idb.cache.players.indexGetAll("playersByTid", [
				PLAYER.FREE_AGENT,
				Infinity,
			]),
		),
		[1, 2],
	);
	assert.deepStrictEqual(
		pids(await idb.cache.players.indexGetAll("playersByTid", schoolTid(3))),
		[3],
	);
	assert.deepStrictEqual(
		pids(
			await idb.cache.players.indexGetAll("playersByTid", [
				SCHOOL_TID_OFFSET,
				Infinity,
			]),
		),
		[3, 4],
	);
	assert.deepStrictEqual(pids(await idb.cache.players.getAllSchools()), [3, 4]);
	assert.deepStrictEqual(
		pids(await idb.cache.players.getAllWithSchools()),
		[1, 2, 3, 4, 5],
	);
	assert.deepStrictEqual(pids(await collegeLevelPlayers()), [3, 4, 5]);
	assert.deepStrictEqual(
		pids(await idb.merged.players.getAll({ activeAndRetired: true })),
		[1, 2],
	);
	assert.deepStrictEqual(
		pids(await idb.merged.players.getAll({ collegePlayers: true })),
		[3, 4],
	);
	// By pid, everyone.
	assert.strictEqual((await idb.merged.players.get(3))?.tid, schoolTid(3));
});

test("signees join their school's roster when their freshman season starts", async () => {
	await resetCache({
		players: [
			cachePlayer(1, PLAYER.COLLEGE, {
				school: { sid: 2, year0: SEASON + 1, recruited: true },
			}),
			cachePlayer(2, schoolTid(2), { school: { sid: 2, year0: SEASON - 1 } }),
		],
	});
	await placeCollegePlayers();
	assert.strictEqual((await idb.cache.players.get(1))!.tid, PLAYER.COLLEGE);
	assert.lengthOf(
		await idb.cache.players.indexGetAll("playersByTid", schoolTid(2)),
		1,
	);

	g.setWithoutSavingToDB("season", SEASON + 1);
	await placeCollegePlayers();
	assert.strictEqual((await idb.cache.players.get(1))!.tid, schoolTid(2));
	assert.deepStrictEqual(
		(await idb.cache.players.indexGetAll("playersByTid", schoolTid(2)))
			.map((p) => p.pid)
			.sort(),
		[1, 2],
	);
	assert.lengthOf(
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE),
		0,
	);
});

// Sync notes a record as an edit first reads it (changeTracker.ts): the ones
// the edit is handed, not every college player there is as well.
test("a read of the pros notes no college players", async () => {
	for (const p of [
		{ pid: 1, tid: 4 },
		{ pid: 2, tid: schoolTid(3) },
	]) {
		await idb.cache.players.put(p as any);
	}
	const noted: unknown[] = [];
	const spy = vi
		.spyOn(changeTracker, "noteRead")
		.mockImplementation((store, id) => {
			noted.push([store, id]);
		});
	changeTracker.enable();
	try {
		await changeTracker.runCaptured(async () => {
			await idb.cache.players.getAll();
			assert.deepEqual(noted.splice(0), [["players", 1]]);
			await idb.cache.players.getAllSchools();
			assert.deepEqual(noted.splice(0), [["players", 2]]);
		});
	} finally {
		spy.mockRestore();
		changeTracker.disable();
		changeTracker.reset();
	}
});
