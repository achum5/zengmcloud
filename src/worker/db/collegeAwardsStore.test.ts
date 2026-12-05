import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { collegeAwardsKey, schoolTid } from "../../common/college.ts";
import type { Awards } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { legacyCollegeGameRow } from "../core/league/createStream.ts";
import {
	upgradeLegacyChanges,
	upgradeLegacySnapshotStores,
} from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// College awards are rows of the pro awards store (league database version
// 96), keyed by the season plus COLLEGE_AWARDS_OFFSET. Pro reads see the pro
// seasons only; college reads get theirs back with the real season.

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
	g.setWithoutSavingToDB("awards", []);
	await resetCache({});
});

const row = (season: number, pid: number, tid: number): Awards => ({
	season,
	bestRecord: -1,
	bestRecordConfs: {},
	bestRecordDivs: {},
	awards: [
		{
			shortName: "DPOY",
			name: "Defensive Player of the Year",
			formula: "",
			showStats: "defense",
			winner: [{ pid, tid }],
		},
	],
});

test("version 96 moves the collegeAwards store's rows into awards", async () => {
	const lid = 9496;
	const old = await openDB(`league${lid}`, 95, {
		upgrade(db) {
			db.createObjectStore("awards", { keyPath: "season" });
			db.createObjectStore("collegeAwards", { keyPath: "season" });
		},
	});
	await old.put("awards", row(SEASON, 1, 0) as any);
	await old.put("collegeAwards", row(SEASON, 2, schoolTid(4)) as any);
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("collegeAwards" as any));
	const rows: any[] = await db.getAll("awards");
	assert.deepStrictEqual(
		rows.map((r) => [r.season, r.awards[0].winner[0].pid]),
		[
			[SEASON, 1],
			[collegeAwardsKey(SEASON), 2],
		],
	);
	db.close();
});

test("pro reads see the pro seasons, college reads the college ones", async () => {
	await idb.league.put("awards", row(SEASON - 1, 1, 0));
	await idb.league.put("awards", {
		...row(SEASON - 1, 2, schoolTid(4)),
		season: collegeAwardsKey(SEASON - 1),
	});
	await idb.cache.awards.put({
		...row(SEASON, 3, schoolTid(5)),
		season: collegeAwardsKey(SEASON),
	});

	assert.deepStrictEqual(
		(await idb.merged.awards.getAll()).map((r) => r.season),
		[SEASON - 1],
	);
	assert.isUndefined(await idb.merged.awards.get(SEASON));
	assert.strictEqual(
		((await idb.merged.awards.get(SEASON - 1))?.awards[0]?.winner[0] as any)
			?.pid,
		1,
	);

	const college = await idb.merged.awards.getAllCollege();
	assert.deepStrictEqual(
		college.map((r) => [r.season, (r.awards[0]!.winner[0] as any).pid]),
		[
			[SEASON - 1, 2],
			[SEASON, 3],
		],
	);
	assert.strictEqual(
		(await idb.merged.awards.getCollege(SEASON))?.season,
		SEASON,
	);
	assert.isUndefined(await idb.merged.awards.getCollege(SEASON - 2));
});

test("an older build's college awards: synced changes, checkpoints, league files", async () => {
	const changes = await upgradeLegacyChanges([
		{
			store: "collegeAwards" as any,
			id: SEASON,
			type: "put",
			value: row(SEASON, 2, schoolTid(4)),
		},
		{ store: "collegeAwards" as any, id: SEASON - 1, type: "delete" },
	]);
	assert.deepStrictEqual(
		changes.map((change) => [
			change.store,
			change.id,
			(change as any).value?.season,
		]),
		[
			["awards", collegeAwardsKey(SEASON), collegeAwardsKey(SEASON)],
			["awards", collegeAwardsKey(SEASON - 1), undefined],
		],
	);

	const stores: Record<string, unknown[]> = {
		awards: [row(SEASON, 1, 0)],
		collegeAwards: [row(SEASON, 2, schoolTid(4))],
		players: [],
	};
	upgradeLegacySnapshotStores(stores);
	assert.notProperty(stores, "collegeAwards");
	assert.deepStrictEqual(
		(stores.awards as any[]).map((r) => r.season),
		[SEASON, collegeAwardsKey(SEASON)],
	);

	const fileRow = legacyCollegeGameRow(
		"collegeAwards" as any,
		row(SEASON, 2, schoolTid(4)),
		new Set(["awards", "collegeAwards"]),
	);
	assert.strictEqual(fileRow?.key, "awards");
	assert.strictEqual(fileRow?.value.season, collegeAwardsKey(SEASON));
	assert.isUndefined(
		legacyCollegeGameRow(
			"collegeAwards" as any,
			row(SEASON, 2, schoolTid(4)),
			new Set(["collegeAwards"]),
		),
	);
});
