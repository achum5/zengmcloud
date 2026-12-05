import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { SCHOOL_TID_OFFSET, schoolTid } from "../../common/college.ts";
import type { LegacySchoolSeason } from "../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { upgradeLegacySnapshotStores } from "../core/sync/normalizeRecords.ts";
import { upgradeLegacyChanges } from "../core/sync/normalizeRecords.ts";
import genSeasonRow from "../core/team/genSeasonRow.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// A school's season is a pro team season row (tid = its school tid) and its
// stats pro team stats rows (league database version 94). Pro code reads pro
// rows only; a read that names a school reads the schools'.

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

const legacy = (sid: number, season = SEASON): LegacySchoolSeason => ({
	rid: `${season}-${sid}`,
	sid,
	season,
	cid: 2,
	gp: 30,
	won: 20,
	lost: 10,
	wonConf: 12,
	lostConf: 6,
	wonHome: 12,
	lostHome: 3,
	wonAway: 8,
	lostAway: 7,
	pts: 2100,
	oppPts: 1950,
	streak: 3,
	prestige: 70,
	seed: 5,
	tourneyRoundsWon: 2,
	confTourneyRoundsWon: 1,
	rank: 18,
	cash: 1234,
	note: "Sweet 16",
	noteBool: 1,
	// pts fg fga tp tpa ft fta orb drb ast tov stl blk pf
	stats: [
		2100, 750, 1650, 240, 700, 360, 500, 300, 750, 420, 360, 210, 120, 540,
	],
	oppStats: [
		1950, 700, 1700, 220, 680, 330, 480, 320, 700, 380, 390, 190, 100, 560,
	],
	overtimes: 2,
	h2h: { 4: [1, 0, 70, 60] },
	h2hPost: {},
});

const proRow = (tid: number, season = SEASON) =>
	genSeasonRow(
		{
			tid,
			cid: 0,
			did: 0,
			region: "Pro",
			name: String(tid),
			abbrev: `P${tid}`,
			colors: ["#000000", "#000000", "#000000"],
			pop: 1,
		} as any,
		undefined,
		season,
		25000,
	);

test("version 94 turns the schoolSeasons store into team seasons and team stats", async () => {
	const lid = 9394;
	const old = await openDB(`league${lid}`, 93, {
		upgrade(db) {
			const teamSeasons = db.createObjectStore("teamSeasons", {
				keyPath: "rid",
				autoIncrement: true,
			});
			teamSeasons.createIndex("season, tid", ["season", "tid"], {
				unique: true,
			});
			teamSeasons.createIndex("tid, season", ["tid", "season"], {
				unique: true,
			});
			const teamStats = db.createObjectStore("teamStats", {
				keyPath: "rid",
				autoIncrement: true,
			});
			teamStats.createIndex("season, tid", ["season", "tid"]);
			db.createObjectStore("schools", { keyPath: "sid" });
			const schoolSeasons = db.createObjectStore("schoolSeasons", {
				keyPath: "rid",
			});
			schoolSeasons.createIndex("noteBool", "noteBool");
		},
	});
	await old.put("teamSeasons", proRow(0) as any);
	await old.put("schools", {
		sid: 3,
		cid: 2,
		region: "Duke",
		name: "Blue Devils",
		abbrev: "DUK",
		colors: ["#003087", "#ffffff", "#000000"],
		prestige: 90,
		pop: 2,
		stadiumCapacity: 9314,
	});
	await old.put("schoolSeasons", legacy(3));
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("schoolSeasons" as any));
	const rows = await db.getAll("teamSeasons");
	assert.deepStrictEqual(
		rows.map((row) => row.tid),
		[0, schoolTid(3)],
	);
	const ss: any = rows[1];
	// The pro row's fields, the school's copied over as a team's are.
	assert.strictEqual(ss.abbrev, "DUK");
	assert.strictEqual(ss.stadiumCapacity, 9314);
	assert.strictEqual(ss.won, 20);
	assert.strictEqual(ss.wonConf, 12);
	assert.strictEqual(ss.tied, 0);
	assert.deepStrictEqual(ss.lastTen, []);
	assert.strictEqual(ss.playoffRoundsWon, 2);
	assert.strictEqual(ss.cash, 1234);
	assert.strictEqual(ss.note, "Sweet 16");
	// The college's own, kept on the row.
	assert.strictEqual(ss.prestige, 70);
	assert.strictEqual(ss.seed, 5);
	assert.strictEqual(ss.rank, 18);
	// (Its head-to-head goes on to the headToHeads store at version 97, when
	// there is one.)
	assert.deepStrictEqual(ss.h2h, { 4: [1, 0, 70, 60] });
	// Gone: what the pro row keeps in team stats.
	for (const key of ["sid", "gp", "pts", "oppPts", "stats", "oppStats"]) {
		assert.notProperty(ss, key);
	}

	const stats: any[] = await db.getAll("teamStats");
	assert.lengthOf(stats, 1);
	const row = stats[0];
	assert.strictEqual(row.tid, schoolTid(3));
	assert.strictEqual(row.playoffs, false);
	assert.strictEqual(row.gp, 30);
	assert.strictEqual(row.pts, 2100);
	assert.strictEqual(row.oppPts, 1950);
	assert.strictEqual(row.fga, 1650);
	assert.strictEqual(row.oppTov, 390);
	// Two 20-minute halves, five on the floor, two overtimes.
	assert.strictEqual(row.min, 5 * (30 * 40 + 2 * 5));
	db.close();
});

test("the cache keeps schools' rows apart: pro reads see pro teams only", async () => {
	await idb.league.put("teamSeasons", { ...proRow(0), rid: 1 } as any);
	await idb.league.put("teamSeasons", { ...proRow(1), rid: 2 } as any);
	await idb.league.put("teamSeasons", {
		...proRow(schoolTid(3)),
		rid: 3,
	} as any);
	await idb.league.put("teamSeasons", {
		...proRow(schoolTid(4)),
		rid: 4,
	} as any);
	await idb.cache._loadStore(
		"teamSeasons",
		idb.league.transaction(["teamSeasons"]),
		SEASON,
		false,
	);

	const tids = (rows: { tid: number }[]) => rows.map((row) => row.tid).sort();
	assert.deepStrictEqual(tids(await idb.cache.teamSeasons.getAll()), [0, 1]);
	assert.deepStrictEqual(
		tids(
			await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
				[SEASON],
				[SEASON, "Z"],
			]),
		),
		[0, 1],
	);
	assert.deepStrictEqual(
		tids(
			await idb.cache.teamSeasons.indexGetAll("teamSeasonsBySeasonTid", [
				[SEASON, SCHOOL_TID_OFFSET],
				[SEASON, "Z"],
			]),
		),
		[schoolTid(3), schoolTid(4)],
	);
	assert.deepStrictEqual(tids(await idb.cache.teamSeasons.getAllSchools()), [
		schoolTid(3),
		schoolTid(4),
	]);
	assert.strictEqual(
		(
			await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
				schoolTid(4),
				SEASON,
			])
		)?.rid,
		4,
	);
	assert.strictEqual((await idb.cache.teamSeasons.get(3))?.tid, schoolTid(3));
	assert.strictEqual(idb.cache._maxIds.teamSeasons, 4);

	// A new school row gets the next rid, and stays apart.
	const rid = await idb.cache.teamSeasons.put(proRow(schoolTid(5)) as any);
	assert.strictEqual(rid, 5);
	assert.deepStrictEqual(tids(await idb.cache.teamSeasons.getAll()), [0, 1]);

	// Merged reads: pro by season, schools by collegeSeason or tid.
	assert.deepStrictEqual(
		tids(await idb.merged.teamSeasons.getAll({ season: SEASON })),
		[0, 1],
	);
	assert.deepStrictEqual(
		tids(await idb.merged.teamSeasons.getAll({ collegeSeason: SEASON })),
		[schoolTid(3), schoolTid(4), schoolTid(5)],
	);
	assert.strictEqual(
		(await idb.merged.teamSeasons.getByTidSeason(schoolTid(5), SEASON))?.rid,
		5,
	);
});

test("a flush writes schools' rows into teamSeasons, and an old season's are read from disk", async () => {
	await resetCache({}, { stubFlush: false });
	idb.cache._db = idb.league;
	await idb.cache.teamSeasons.put(proRow(0) as any);
	await idb.cache.teamSeasons.put(proRow(schoolTid(3)) as any);
	await idb.cache.flush();
	assert.deepStrictEqual(
		(await idb.league.getAll("teamSeasons")).map((row) => row.tid),
		[0, schoolTid(3)],
	);

	// Seasons the cache doesn't hold.
	await idb.league.put("teamSeasons", {
		...proRow(schoolTid(3), SEASON - 5),
		rid: 10,
	} as any);
	await idb.league.put("teamSeasons", {
		...proRow(0, SEASON - 5),
		rid: 11,
	} as any);
	assert.deepStrictEqual(
		(await idb.merged.teamSeasons.getAll({ season: SEASON - 5 })).map(
			(row) => row.tid,
		),
		[0],
	);
	assert.deepStrictEqual(
		(await idb.merged.teamSeasons.getAll({ collegeSeason: SEASON - 5 })).map(
			(row) => row.tid,
		),
		[schoolTid(3)],
	);
	assert.deepStrictEqual(
		(await idb.merged.teamSeasons.getAll({ tid: schoolTid(3) }))
			.map((row) => row.season)
			.sort(),
		[SEASON - 5, SEASON],
	);
});

test("an old build's school seasons: checkpoints converted, single changes dropped", async () => {
	const stores: Record<string, unknown[]> = {
		schools: [],
		teamSeasons: [proRow(0)],
		teamStats: [],
		schoolSeasons: [legacy(3)],
	};
	upgradeLegacySnapshotStores(stores);
	assert.notProperty(stores, "schoolSeasons");
	assert.deepStrictEqual(
		(stores.teamSeasons as any[]).map((row) => row.tid),
		[0, schoolTid(3)],
	);
	assert.deepStrictEqual(
		(stores.teamStats as any[]).map((row) => [row.tid, row.gp]),
		[[schoolTid(3), 30]],
	);

	const changes = await upgradeLegacyChanges([
		{
			store: "schoolSeasons" as any,
			id: "2026-3",
			type: "put",
			value: legacy(3),
		},
		{ store: "teamSeasons", id: 1, type: "put", value: proRow(0) },
	]);
	assert.deepStrictEqual(
		changes.map((change) => change.store),
		["teamSeasons"],
	);
});
