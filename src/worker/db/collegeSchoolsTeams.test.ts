import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { schoolBudgetFor } from "../../common/collegeBudget.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { addSchoolsFromFile } from "../core/league/createStream.ts";
import {
	upgradeLegacyChanges,
	upgradeLegacySnapshotStores,
} from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// Schools are rows of the pro teams store (league database version 102),
// tid = the school's tid, with every field a pro team's row has and the
// college's own; before, they had a store of their own keyed by sid. Pro
// reads of the cache (teams.getAll, so numTeams and every loop over the
// teams) never see them.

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

const proTeam = (tid: number) =>
	({
		tid,
		cid: 0,
		did: 0,
		region: `Region ${tid}`,
		name: `Team ${tid}`,
		abbrev: `T${tid}`,
		colors: ["#000000", "#ffffff", "#888888"],
		budget: {
			ticketPrice: 35,
			coaching: 50,
			facilities: 50,
			health: 50,
			scouting: 50,
		},
		initialBudget: { coaching: 50, facilities: 50, health: 50, scouting: 50 },
		strategy: "contending",
		pop: 3,
		stadiumCapacity: 25000,
		adjustForInflation: true,
		disabled: false,
		keepRosterSorted: true,
		playThroughInjuries: [0, 4],
	}) as any;

// Schools as an older build saved them in their own store: one a coach
// runs (his budget, his lineup kept unsorted, recruiting under way), one
// never given a budget.
const oldSchools = () => [
	{
		sid: 3,
		cid: 2,
		region: "Duke",
		name: "Blue Devils",
		abbrev: "DUK",
		colors: ["#003087", "#ffffff", "#000000"],
		state: "NC",
		prestige: 90,
		facilities: 88,
		pop: 2,
		stadiumCapacity: 9314,
		keepRosterSorted: false,
		budget: {
			coaching: 80,
			facilities: 60,
			health: 40,
			scouting: 20,
			ticketPrice: 61,
		},
		autoTicketPrice: false,
		promiseTrust: 0.8,
		recruiting: { season: SEASON, targets: [] },
	},
	{
		sid: 5,
		cid: 7,
		region: "Wofford",
		name: "Terriers",
		abbrev: "WOF",
		colors: ["#886828", "#000000", "#ffffff"],
		state: "SC",
		prestige: 30,
		facilities: 25,
		pop: 0.5,
		stadiumCapacity: 3500,
		keepRosterSorted: true,
	},
];

// What an old school's row looks like in the teams store.
const checkRow = (row: any, old: any) => {
	assert.strictEqual(row.tid, schoolTid(old.sid));
	assert.strictEqual(row.sid, old.sid);
	// No divisions in college: each conference is its own.
	assert.strictEqual(row.did, old.cid);
	for (const key of [
		"cid",
		"region",
		"name",
		"abbrev",
		"state",
		"prestige",
		"facilities",
		"pop",
		"stadiumCapacity",
		"keepRosterSorted",
	]) {
		assert.deepStrictEqual(row[key], old[key], key);
	}
	// A pro team's fields.
	assert.deepStrictEqual(row.budget, old.budget ?? schoolBudgetFor(old, false));
	assert.deepStrictEqual(row.initialBudget, {
		coaching: row.budget.coaching,
		facilities: row.budget.facilities,
		health: row.budget.health,
		scouting: row.budget.scouting,
	});
	assert.strictEqual(row.strategy, "rebuilding");
	assert.strictEqual(row.adjustForInflation, false);
	assert.strictEqual(row.disabled, false);
	assert.lengthOf(row.playThroughInjuries, 2);
};

test("version 102 moves the schools store into teams; checkpoints too", async () => {
	const lid = 102;
	const old = await openDB(`league${lid}`, 101, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			db.createObjectStore("teams", { keyPath: "tid" });
			db.createObjectStore("schools", { keyPath: "sid" });
		},
	});
	await old.put("teams", proTeam(0));
	await old.put("teams", proTeam(1));
	for (const s of oldSchools()) {
		await old.put("schools" as any, s as any);
	}
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("schools" as any));
	const teams: any[] = await db.getAll("teams");
	assert.deepStrictEqual(
		teams.map((t) => t.tid),
		[0, 1, schoolTid(3), schoolTid(5)],
	);
	// The pro teams as they were.
	assert.deepStrictEqual(teams[0], proTeam(0));
	const [duke, wofford] = oldSchools();
	checkRow(teams[2], duke);
	checkRow(teams[3], wofford);
	// The college's own, kept on the row.
	assert.strictEqual(teams[2].promiseTrust, 0.8);
	assert.strictEqual(teams[2].autoTicketPrice, false);
	assert.deepStrictEqual(teams[2].recruiting, duke!.recruiting);
	db.close();

	const stores: Record<string, unknown[]> = {
		teams: [proTeam(0)],
		schools: oldSchools(),
	};
	upgradeLegacySnapshotStores(stores);
	assert.notProperty(stores, "schools");
	assert.deepStrictEqual(
		(stores.teams as any[]).map((t) => t.tid),
		[0, schoolTid(3), schoolTid(5)],
	);
	checkRow(stores.teams![1], duke);
});

test("an old build's change to a school is a change to its teams row", async () => {
	const [duke] = oldSchools();
	const changes = await upgradeLegacyChanges([
		{ store: "schools" as any, id: 3, type: "put", value: duke },
		{ store: "schools" as any, id: 5, type: "delete" },
		{ store: "teams", id: 0, type: "put", value: proTeam(0) },
	]);
	assert.deepStrictEqual(
		changes.map((change) => [change.store, change.id, change.type]),
		[
			["teams", schoolTid(3), "put"],
			["teams", schoolTid(5), "delete"],
			["teams", 0, "put"],
		],
	);
	checkRow(changes[0]!.value, duke);
});

test("the cache keeps schools' rows apart: pro reads see pro teams only", async () => {
	await resetCache({ teams: [proTeam(0), proTeam(1)] }, { stubFlush: false });
	idb.cache._db = idb.league;
	const [duke, wofford] = oldSchools();
	await idb.cache.schools.put(structuredClone(duke) as any);
	await idb.cache.schools.put(structuredClone(wofford) as any);

	const tids = (rows: { tid: number }[]) => rows.map((row) => row.tid).sort();
	assert.deepStrictEqual(tids(await idb.cache.teams.getAll()), [0, 1]);
	assert.deepStrictEqual(
		Object.keys(await idb.cache.teams.getAllByKey()).map(Number),
		[0, 1],
	);
	assert.deepStrictEqual(tids(await idb.cache.teams.getAllSchools()), [
		schoolTid(3),
		schoolTid(5),
	]);
	assert.deepStrictEqual(tids(await idb.cache.schools.getAll()), [
		schoolTid(3),
		schoolTid(5),
	]);
	// The same row by tid or by sid.
	const row = await idb.cache.teams.get(schoolTid(3));
	assert.strictEqual(row, (await idb.cache.schools.get(3)) as any);
	checkRow(row, duke);

	// A conference move keeps did with it.
	const s = (await idb.cache.schools.get(5))!;
	s.cid = 4;
	await idb.cache.schools.put(s);
	assert.strictEqual((await idb.cache.teams.get(schoolTid(5)))?.did, 4);

	// Saved in the teams store, and read back onto the school shelf.
	await idb.cache.flush();
	assert.deepStrictEqual(tids(await idb.league.getAll("teams")), [
		0,
		1,
		schoolTid(3),
		schoolTid(5),
	]);
	await idb.cache._loadStore(
		"teams",
		idb.league.transaction(["teams"]),
		SEASON,
		false,
	);
	assert.deepStrictEqual(tids(await idb.cache.teams.getAll()), [0, 1]);
	assert.strictEqual((await idb.cache.schools.get(5))?.did, 4);

	// Deleting a school.
	await idb.cache.schools.delete(5);
	assert.isUndefined(await idb.cache.teams.get(schoolTid(5)));
	assert.deepStrictEqual(tids(await idb.cache.teams.getAll()), [0, 1]);
});

test("a league file's schools: rows of teams with their seasons and stats, or an old file's schools store", async () => {
	await resetCache({});
	const [duke, wofford] = oldSchools();
	const exported = {
		...structuredClone(duke),
		tid: schoolTid(3),
		did: 2,
		seasons: [{ rid: 40, tid: schoolTid(3), season: SEASON, won: 20 }],
		stats: [{ rid: 41, tid: schoolTid(3), season: SEASON, playoffs: false }],
	};
	await addSchoolsFromFile([exported, structuredClone(wofford)], false);

	const schools = await idb.cache.schools.getAll();
	assert.lengthOf(schools, 2);
	checkRow(await idb.cache.schools.get(3), duke);
	checkRow(await idb.cache.schools.get(5), wofford);
	assert.notProperty(await idb.cache.schools.get(3), "seasons");
	assert.notProperty(await idb.cache.schools.get(3), "stats");
	assert.deepStrictEqual(await idb.cache.teams.getAll(), []);

	// Renumbered, as a pro team's are from a file that isn't a synced league's.
	const seasons = await idb.cache.teamSeasons.getAllSchools();
	assert.lengthOf(seasons, 1);
	assert.strictEqual(seasons[0]!.won, 20);
	assert.notStrictEqual(seasons[0]!.rid, 40);
	const stats = await idb.cache.teamStats.getAllSchools();
	assert.lengthOf(stats, 1);
	assert.strictEqual(stats[0]!.tid, schoolTid(3));
});
