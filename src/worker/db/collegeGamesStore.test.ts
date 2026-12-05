import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import {
	type LegacyCollegeGame,
	proGameOfLegacy,
} from "../../common/collegeBox.ts";
import { schoolTid } from "../../common/college.ts";
import type { Game } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { legacyCollegeGameRow } from "../core/league/createStream.ts";
import {
	upgradeLegacyChanges,
	upgradeLegacySnapshotStores,
} from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// College games are rows of the games store (league database version 93),
// by their own gids (season * 100000 + n) and school tids. Pro code reads the
// pro ones only; college pages read theirs with the college selectors.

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

const legacy = (
	gid: number,
	season: number,
	day: number,
	homeSid: number,
	awaySid: number,
): LegacyCollegeGame => ({
	gid,
	season,
	day,
	kind: "reg",
	overtimes: 0,
	teams: [
		{ sid: homeSid, pts: 70, ptsQtrs: [], stats: [] },
		{ sid: awaySid, pts: 60, ptsQtrs: [], stats: [] },
	],
	won: { sid: homeSid, pts: 70 },
	lost: { sid: awaySid, pts: 60 },
});
const collegeGame = (
	n: number,
	day: number,
	homeSid: number,
	awaySid: number,
	season = SEASON,
	note?: string,
) => ({
	...proGameOfLegacy(
		legacy(season * 100000 + n, season, day, homeSid, awaySid),
	),
	...(note ? { note, noteBool: 1 as const } : {}),
});
const proGame = (gid: number, day: number, season = SEASON, note?: string) =>
	({
		gid,
		season,
		day,
		att: 0,
		numPeriods: 4,
		overtimes: 0,
		playoffs: false,
		teams: [
			{ tid: 0, pts: 100, players: [] },
			{ tid: 1, pts: 90, players: [] },
		],
		won: { tid: 0, pts: 100 },
		lost: { tid: 1, pts: 90 },
		...(note ? { note, noteBool: 1 } : {}),
	}) as unknown as Game;

const gids = (games: { gid: number }[]) =>
	games.map((game) => game.gid).sort((a, b) => a - b);

test("version 93 moves the college games store's rows into games", async () => {
	const lid = 9293;
	const old = await openDB(`league${lid}`, 92, {
		upgrade(db) {
			const games = db.createObjectStore("games", { keyPath: "gid" });
			games.createIndex("season", "season");
			games.createIndex("noteBool", "noteBool");
			const college = db.createObjectStore("collegeGames", {
				keyPath: "gid",
			});
			college.createIndex("season", "season");
		},
	});
	await old.put("games", proGame(5, 3) as any);
	// One saved before college games were pro games (version 91 converts those
	// in place, but a row like it must still come over right).
	await old.put("collegeGames", legacy(SEASON * 100000 + 1, SEASON, 4, 2, 3));
	await old.put("collegeGames", collegeGame(2, 4, 0, 1) as any);
	old.close();

	const db = await connectLeague(lid);
	assert.isFalse(db.objectStoreNames.contains("collegeGames" as any));
	const indexNames = db.transaction("games").store.indexNames as any;
	for (const name of ["won.tid, season", "lost.tid, season", "season, day"]) {
		assert.isTrue(indexNames.contains(name), name);
	}
	assert.deepStrictEqual(gids(await db.getAll("games")), [
		5,
		SEASON * 100000 + 1,
		SEASON * 100000 + 2,
	]);
	const converted: any = await db.get("games", SEASON * 100000 + 1);
	assert.strictEqual(converted.won.tid, schoolTid(2));
	assert.deepStrictEqual(
		(
			await db.getAllFromIndex(
				"games",
				"won.tid, season",
				IDBKeyRange.only([schoolTid(0), SEASON]),
			)
		).map((game) => game.gid),
		[SEASON * 100000 + 2],
	);
	db.close();
});

test("the cache holds the season's pro games; college games written are kept apart", async () => {
	await idb.league.put("games", proGame(5, 3));
	await idb.league.put("games", proGame(6, 4));
	await idb.league.put("games", proGame(2, 90, SEASON - 1));
	await idb.league.put("games", collegeGame(1, 3, 0, 1));
	await idb.league.put("games", collegeGame(2, 4, 2, 3));

	// A filled cache: this season's pro games, and the pro gids go on from
	// the last pro one, not from the college ones.
	await idb.cache._loadStore(
		"games",
		idb.league.transaction(["games"]),
		SEASON,
		false,
	);
	assert.deepStrictEqual(gids(await idb.cache.games.getAll()), [5, 6]);
	assert.strictEqual(idb.cache._maxIds.games, 6);

	// A college game written: by gid only, not in the pro lists.
	const written = collegeGame(3, 5, 4, 5);
	await idb.cache.games.put(written);
	assert.strictEqual(await idb.cache.games.get(written.gid), written);
	assert.deepStrictEqual(gids(await idb.cache.games.getAll()), [5, 6]);
	assert.notProperty(await idb.cache.games.getAllByKey(), String(written.gid));
	assert.strictEqual(idb.cache._maxIds.games, 6);
	assert.deepStrictEqual(Object.keys(await idb.cache.collegeGamesByKey()), [
		String(written.gid),
	]);

	// A pro schedule game gets the next pro gid.
	const gid = await idb.cache.schedule.add({
		awayTid: 1,
		homeTid: 0,
		day: 6,
	} as any);
	assert.strictEqual(gid, 7);

	await idb.cache.games.delete(written.gid);
	assert.isUndefined(await idb.cache.games.get(written.gid));
	assert.isTrue(idb.cache.games.hasPendingDelete(written.gid));
});

test("a flush writes college games into the games store", async () => {
	await resetCache({}, { stubFlush: false });
	idb.cache._db = idb.league;
	const written = collegeGame(3, 5, 4, 5);
	await idb.cache.games.put(written);
	await idb.cache.games.put(proGame(8, 5));
	await idb.cache.flush();
	assert.deepStrictEqual(gids(await idb.league.getAll("games")), [
		8,
		written.gid,
	]);

	await idb.cache.games.delete(written.gid);
	await idb.cache.flush();
	assert.deepStrictEqual(gids(await idb.league.getAll("games")), [8]);
});

test("pro reads of the games store see pro games, college selectors college ones", async () => {
	// Last season, on disk only.
	await idb.league.put("games", proGame(2, 90, SEASON - 1, "pro note"));
	await idb.league.put("games", proGame(3, 91, SEASON - 1));
	await idb.league.put("games", collegeGame(1, 3, 0, 1, SEASON - 1, "c note"));
	await idb.league.put("games", collegeGame(2, 3, 2, 3, SEASON - 1));
	// This season: pro games in the cache as a filled cache has them, college
	// ones on disk and one not flushed yet.
	await idb.cache.games.put(proGame(5, 3));
	await idb.league.put("games", collegeGame(1, 3, 0, 1));
	await idb.league.put("games", collegeGame(2, 3, 1, 2));
	await idb.cache.games.put(collegeGame(3, 4, 0, 2));

	const merged = idb.merged.games;
	assert.deepStrictEqual(
		gids(await merged.getAll({ season: SEASON - 1 })),
		[2, 3],
	);
	assert.deepStrictEqual(gids(await merged.getAll({ season: SEASON })), [5]);
	assert.deepStrictEqual(gids(await merged.getAll({ note: true })), [2]);
	assert.deepStrictEqual(gids(await merged.getAll()), [2, 3, 5]);

	const c = (n: number, season = SEASON) => season * 100000 + n;
	assert.deepStrictEqual(gids(await merged.getAll({ collegeSeason: SEASON })), [
		c(1),
		c(2),
		c(3),
	]);
	assert.deepStrictEqual(
		gids(await merged.getAll({ collegeSeason: SEASON - 1 })),
		[c(1, SEASON - 1), c(2, SEASON - 1)],
	);
	assert.deepStrictEqual(
		gids(await merged.getAll({ schoolTid: schoolTid(0), season: SEASON })),
		[c(1), c(3)],
	);
	assert.deepStrictEqual(
		gids(await merged.getAll({ collegeDay: 3, season: SEASON })),
		[c(1), c(2)],
	);
	assert.deepStrictEqual(gids(await merged.getAll({ collegeNote: true })), [
		c(1, SEASON - 1),
	]);
	// By gid: either kind, from disk or the cache.
	assert.deepStrictEqual(
		gids(await merged.getAll({ gids: [5, c(3), c(1, SEASON - 1)] })),
		[5, c(1, SEASON - 1), c(3)],
	);
	assert.strictEqual((await merged.get(c(3)))?.gid, c(3));

	// The cache's copy wins over the disk's.
	const changed = collegeGame(2, 3, 1, 2);
	changed.att = 1234;
	await idb.cache.games.put(changed);
	assert.strictEqual(
		(await merged.getAll({ collegeSeason: SEASON })).find(
			(game) => game.gid === c(2),
		)?.att,
		1234,
	);
});

test("an older build's college games: synced changes, checkpoints, league files", async () => {
	const game = collegeGame(1, 3, 0, 1);
	const changes = await upgradeLegacyChanges([
		{ store: "collegeGames" as any, id: game.gid, type: "put", value: game },
		{ store: "games", id: 5, type: "put", value: proGame(5, 3) },
	]);
	assert.deepStrictEqual(
		changes.map((change) => [change.store, change.id]),
		[
			["games", game.gid],
			["games", 5],
		],
	);

	const stores: Record<string, unknown[]> = {
		games: [proGame(5, 3)],
		collegeGames: [game],
		players: [],
	};
	upgradeLegacySnapshotStores(stores);
	assert.notProperty(stores, "collegeGames");
	assert.deepStrictEqual(gids(stores.games as Game[]), [5, game.gid]);

	const kept = new Set(["games", "collegeGames"]);
	const row = legacyCollegeGameRow(
		"collegeGames" as any,
		legacy(game.gid, SEASON, 3, 0, 1),
		kept,
	);
	assert.strictEqual(row?.key, "games");
	assert.strictEqual(row?.value.won.tid, schoolTid(0));
	assert.isUndefined(
		legacyCollegeGameRow(
			"collegeGames" as any,
			game,
			new Set(["collegeGames"]),
		),
	);
	assert.deepStrictEqual(legacyCollegeGameRow("games", game, kept), {
		key: "games",
		value: game,
	});
});
