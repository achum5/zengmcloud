import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import type { LegacyCollegeScheduleGame } from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { legacyCollegeGameRow } from "../core/league/createStream.ts";
import {
	upgradeLegacyChanges,
	upgradeLegacySnapshotStores,
} from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// The college schedule is rows of the pro schedule store (league database
// version 95), by college gids and school tids. Pro code reads and clears
// the pro rows only.

const SEASON = 2026;
const GID = SEASON * 100000;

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

const legacy = (n: number, day: number): LegacyCollegeScheduleGame => ({
	gid: GID + n,
	day,
	homeSid: 2,
	awaySid: 3,
	kind: "conf",
});

const college = (n: number, day: number) => ({
	gid: GID + n,
	day,
	homeTid: schoolTid(0),
	awayTid: schoolTid(1),
	kind: "reg" as const,
});

const pro = (gid: number, day: number) => ({
	gid,
	day,
	homeTid: 0,
	awayTid: 1,
});

test("version 95 moves the college schedule store's rows into schedule", async () => {
	const lid = 9495;
	const old = await openDB(`league${lid}`, 94, {
		upgrade(db) {
			db.createObjectStore("schedule", { keyPath: "gid", autoIncrement: true });
			db.createObjectStore("collegeSchedule", { keyPath: "gid" });
		},
	});
	await old.put("schedule", pro(5, 3) as any);
	await old.put("collegeSchedule", legacy(1, 4) as any);
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("collegeSchedule" as any));
	const rows: any[] = await db.getAll("schedule");
	assert.deepStrictEqual(
		rows.map((row) => row.gid),
		[5, GID + 1],
	);
	assert.deepStrictEqual(rows[1], {
		gid: GID + 1,
		day: 4,
		homeTid: schoolTid(2),
		awayTid: schoolTid(3),
		kind: "conf",
	});
	db.close();
});

test("the cache keeps college schedule rows apart from the pro schedule", async () => {
	await idb.league.put("schedule", pro(5, 3));
	await idb.league.put("schedule", college(1, 3) as any);
	await idb.cache._loadStore(
		"schedule",
		idb.league.transaction(["schedule"]),
		SEASON,
		false,
	);
	assert.deepStrictEqual(
		(await idb.cache.schedule.getAll()).map((row) => row.gid),
		[5],
	);
	assert.deepStrictEqual(
		(await idb.cache.collegeSchedule()).map((row) => row.gid),
		[GID + 1],
	);
	// Pro gids go on from the last pro one.
	assert.strictEqual(idb.cache._maxIds.schedule, 5);

	await idb.cache.schedule.put(college(2, 4));
	assert.strictEqual(idb.cache._maxIds.schedule, 5);
	assert.strictEqual((await idb.cache.schedule.get(GID + 2))?.day, 4);

	// The pro schedule cleared (as at the playoffs): the college one stays.
	await idb.cache.schedule.clear();
	assert.deepStrictEqual(await idb.cache.schedule.getAll(), []);
	assert.strictEqual((await idb.cache.collegeSchedule()).length, 2);

	await idb.cache.clearCollegeSchedule();
	assert.deepStrictEqual(await idb.cache.collegeSchedule(), []);
	assert.isTrue(idb.cache.schedule.hasPendingDelete(GID + 1));
});

test("an older build's college schedule: synced changes, checkpoints, league files", async () => {
	const changes = await upgradeLegacyChanges([
		{
			store: "collegeSchedule" as any,
			id: GID + 1,
			type: "put",
			value: legacy(1, 4),
		},
		{ store: "collegeSchedule" as any, id: GID + 2, type: "delete" },
	]);
	assert.deepStrictEqual(
		changes.map((change) => [
			change.store,
			change.id,
			(change as any).value?.homeTid,
		]),
		[
			["schedule", GID + 1, schoolTid(2)],
			["schedule", GID + 2, undefined],
		],
	);

	const stores: Record<string, unknown[]> = {
		schedule: [pro(5, 3)],
		collegeSchedule: [legacy(1, 4)],
		players: [],
	};
	upgradeLegacySnapshotStores(stores);
	assert.notProperty(stores, "collegeSchedule");
	assert.deepStrictEqual(
		(stores.schedule as any[]).map((row) => [row.gid, row.homeTid]),
		[
			[5, 0],
			[GID + 1, schoolTid(2)],
		],
	);

	const row = legacyCollegeGameRow(
		"collegeSchedule" as any,
		legacy(1, 4),
		new Set(["schedule", "collegeSchedule"]),
	);
	assert.strictEqual(row?.key, "schedule");
	assert.strictEqual(row?.value.awayTid, schoolTid(3));
	assert.isUndefined(
		legacyCollegeGameRow(
			"collegeSchedule" as any,
			legacy(1, 4),
			new Set(["collegeSchedule"]),
		),
	);
});
