import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { moveLegacySchoolLineup } from "../../common/collegeLineup.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { upgradeLegacySnapshotStores } from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// A school's lineup is saved as BBGM saves a team's (league database
// version 101): each player's rosterOrder and ptModifier, and the school's
// keepRosterSorted. An older build kept the coach's on the school (lineup,
// playingTime).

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

// School 3's coach set his lineup (pid 3 starting ahead of pid 1, pid 2
// new since) and sat pid 1 down; school 5 is a computer school's.
const oldSchools = () => [
	{ sid: 3, lineup: [3, 1], playingTime: { 1: 0.75 } },
	{ sid: 5 },
];
const oldPlayers = () => [
	{ pid: 1, tid: schoolTid(3), value: 70, rosterOrder: 666, ptModifier: 1 },
	{ pid: 2, tid: schoolTid(3), value: 80, rosterOrder: 666, ptModifier: 1 },
	{ pid: 3, tid: schoolTid(3), value: 50, rosterOrder: 666, ptModifier: 1 },
	{ pid: 4, tid: schoolTid(5), value: 40, rosterOrder: 666, ptModifier: 1 },
	{ pid: 5, tid: schoolTid(5), value: 60, rosterOrder: 666, ptModifier: 1 },
	// A pro: untouched.
	{ pid: 6, tid: 4, value: 90, rosterOrder: 2, ptModifier: 1.25 },
];

const expected = new Map([
	[1, { rosterOrder: 1, ptModifier: 0.75 }],
	[2, { rosterOrder: 2, ptModifier: 1 }],
	[3, { rosterOrder: 0, ptModifier: 1 }],
	[4, { rosterOrder: 1, ptModifier: 1 }],
	[5, { rosterOrder: 0, ptModifier: 1 }],
	[6, { rosterOrder: 2, ptModifier: 1.25 }],
]);

const check = (players: any[], schools: any[]) => {
	for (const p of players) {
		const want = expected.get(p.pid)!;
		assert.strictEqual(p.rosterOrder, want.rosterOrder, `pid ${p.pid} order`);
		assert.strictEqual(p.ptModifier, want.ptModifier, `pid ${p.pid} pt`);
	}
	const bySid = new Map(schools.map((s) => [s.sid, s]));
	assert.isFalse(bySid.get(3).keepRosterSorted);
	assert.isTrue(bySid.get(5).keepRosterSorted);
	for (const s of schools) {
		assert.notProperty(s, "lineup");
		assert.notProperty(s, "playingTime");
	}
};

test("version 101 moves school lineups onto the players; checkpoints too", async () => {
	const lid = 101;
	const old = await openDB(`league${lid}`, 100, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			db.createObjectStore("schools", { keyPath: "sid" });
			db.createObjectStore("teams", { keyPath: "tid" });
			const players = db.createObjectStore("players", {
				keyPath: "pid",
				autoIncrement: true,
			});
			players.createIndex("tid", "tid");
		},
	});
	await old.put("gameAttributes", { key: "season", value: SEASON });
	for (const s of oldSchools()) {
		await old.put("schools" as any, s as any);
	}
	for (const p of oldPlayers()) {
		await old.put("players", p as any);
	}
	old.close();

	const db = await connectLeague(lid);
	check(
		(await db.getAll("players")) as any[],
		// (Rows of teams since version 102.)
		(await db.getAll("teams")) as any[],
	);
	db.close();

	const stores: Record<string, unknown[]> = {
		gameAttributes: [{ key: "season", value: SEASON }],
		schools: oldSchools(),
		players: oldPlayers(),
	};
	upgradeLegacySnapshotStores(stores);
	check(stores.players as any[], stores.teams as any[]);
});

test("a school saved since version 101 is left alone", () => {
	const s = { sid: 3, keepRosterSorted: false };
	const roster = [{ pid: 1, value: 1, rosterOrder: 4, ptModifier: 1.5 }];
	assert.deepEqual(moveLegacySchoolLineup(s, roster), []);
	assert.strictEqual(roster[0]!.rosterOrder, 4);
});
