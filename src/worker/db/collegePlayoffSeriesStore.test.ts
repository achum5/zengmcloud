import * as fakeIndexedDB from "fake-indexeddb";
import { openDB } from "@dumbmatter/idb";
import { afterAll, assert, beforeAll, beforeEach, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import {
	collegePlayoffKey,
	collegePlayoffRow,
	legacyCollegePlayoffRows,
	rebuildConf,
	rebuildNational,
} from "../../common/collegePlayoffSeries.ts";
import type { CollegeBracket } from "../../common/collegeTypes.ts";
import type { PlayoffSeries } from "../../common/types.ts";
import { resetCache, resetG } from "../../test/helpers.ts";
import { upgradeLegacySnapshotStores } from "../core/sync/normalizeRecords.ts";
import { g } from "../util/index.ts";
import { STORES } from "./Cache.ts";
import { connectLeague, idb } from "./index.ts";

// The college level's tournaments are rows of the pros' playoffSeries store
// (league database version 98), in the pros' shape, keyed apart from the
// pros' seasons.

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

// A 68-team national field as an older build kept it on the schools' rows:
// four regions of 16, the four 16 lines each two schools (opening games, the
// first of each won). The better seed wins every game; region 0's 1 seed is
// the champion, region 1's the runner-up.
const nationalRows = (season = SEASON) => {
	const rows: any[] = [];
	let sid = 0;
	const roundsWon = (region: number, seed: number) =>
		seed === 1
			? region === 0
				? 6
				: region === 1
					? 5
					: 4
			: seed <= 2
				? 3
				: seed <= 4
					? 2
					: seed <= 8
						? 1
						: 0;
	for (let region = 0; region < 4; region++) {
		for (let seed = 1; seed <= 16; seed++) {
			for (let k = 0; k < (seed === 16 ? 2 : 1); k++) {
				rows.push({
					tid: schoolTid(sid),
					season,
					cid: sid % 4,
					seed,
					tourneyRegion: region,
					tourneyOpening: seed === 16 ? (k === 0 ? "won" : "lost") : undefined,
					playoffRoundsWon: roundsWon(region, seed),
					confTourneyRoundsWon: 0,
				});
				sid += 1;
			}
		}
	}
	return rows;
};

test("the national tournament: an opening round as the pros' byes, then the 64", () => {
	const rows = nationalRows();
	const bracket = rebuildNational(rows, "National Tournament")!;
	const row = collegePlayoffRow(bracket, SEASON, () => 0);
	assert.strictEqual(row.season, collegePlayoffKey(SEASON, 0));
	assert.deepStrictEqual(
		row.series.map((round) => round.length),
		[64, 32, 16, 8, 4, 2, 1],
	);
	// Round 0: 60 straight through, 4 opening games.
	const games = row.series[0]!.filter((m) => m.away);
	assert.strictEqual(games.length, 4);
	assert.isTrue(
		row.series[0]!.filter((m) => !m.away).every((m) => m.home.won === 0),
	);
	// Round 0 pairs into the round of 64, as the pros' rounds do.
	for (const [j, m] of row.series[1]!.entries()) {
		const fed = [row.series[0]![2 * j]!, row.series[0]![2 * j + 1]!].map(
			(x) => (x.away ? (x.home.won ? x.home : x.away) : x.home).tid,
		);
		assert.deepStrictEqual(fed.sort(), [m.home.tid, m.away!.tid].sort());
	}
	assert.strictEqual(row.college.champion, rows[0].tid);
	const final = row.series[6]![0]!;
	assert.deepStrictEqual(
		[final.home.tid, final.away!.tid].sort(),
		[rows[0].tid, rows[17].tid].sort(),
	);
	assert.strictEqual(row.currentRound, 6);
});

test("a live bracket: a slot waiting on its opening game, later rounds not made yet", () => {
	const bracket: CollegeBracket = {
		id: "national",
		kind: "ncaa",
		name: "National Tournament",
		rounds: [
			[
				{
					slots: [
						{ sid: 100, seed: 16 },
						{ sid: 101, seed: 16 },
					],
					day: 148,
					region: 0,
					gid: 5,
				},
			],
			[
				{
					slots: [
						{ sid: 1, seed: 1 },
						{ from: { round: 0, game: 0, take: "W" }, seed: 16 },
					],
					day: 150,
					region: 0,
				},
				{
					slots: [
						{ sid: 8, seed: 8 },
						{ sid: 9, seed: 9 },
					],
					day: 150,
					region: 0,
				},
			],
			[
				{
					slots: [
						{ from: { round: 1, game: 0, take: "W" } },
						{ from: { round: 1, game: 1, take: "W" } },
					],
					day: 152,
				},
			],
		],
	};
	const row = collegePlayoffRow(bracket, SEASON, () => 3);
	assert.strictEqual(row.series[0]!.length, 4);
	assert.deepStrictEqual(row.series[0]![1]!.gids, [5]);
	const first = row.series[1]![0]!;
	assert.strictEqual(first.home.tid, schoolTid(1));
	assert.isTrue(first.away!.pendingPlayIn);
	assert.strictEqual(first.away!.seed, 16);
	assert.deepStrictEqual(row.series[2], []);
	assert.strictEqual(row.currentRound, 1);
});

test("a conference tournament with byes, and an event's championship bracket", () => {
	const rows: any[] = [1, 2, 3, 4, 5].map((seed) => ({
		tid: schoolTid(seed),
		season: SEASON,
		cid: 7,
		confSeed: seed,
		// 1 beats 4/5's winner and 2, 5 beat 4.
		confTourneyRoundsWon: seed === 1 ? 3 : seed === 2 ? 2 : seed === 5 ? 1 : 0,
		playoffRoundsWon: -1,
	}));
	const conf = rebuildConf(rows, 7, "Seven Tournament", new Map())!;
	const confRow = collegePlayoffRow(conf, SEASON, () => 7);
	assert.strictEqual(confRow.season, collegePlayoffKey(SEASON, 107));
	assert.deepStrictEqual(
		confRow.series.map((round) => round.length),
		[4, 2, 1],
	);
	// Three byes (no away, won 0), one game.
	assert.deepStrictEqual(
		confRow.series[0]!.map((m) => [m.home.seed, m.away?.seed, m.home.won]),
		[
			[1, undefined, 0],
			[4, 5, 0],
			[2, undefined, 0],
			[3, undefined, 0],
		],
	);
	assert.strictEqual(confRow.series[0]![1]!.away!.won, 1);
	assert.strictEqual(confRow.college.champion, schoolTid(1));

	const slot = (sid: number, seed: number) => ({ sid, seed });
	const from = (round: number, game: number, take: "W" | "L") => ({
		from: { round, game, take },
	});
	const event: CollegeBracket = {
		id: "event-3",
		kind: "event",
		name: "Harbor Lights Classic",
		rounds: [
			[
				{ slots: [slot(1, 1), slot(4, 4)], day: 30, winner: 1, pts: [80, 70] },
				{ slots: [slot(2, 2), slot(3, 3)], day: 30, winner: 3, pts: [60, 61] },
			],
			[
				{ slots: [from(0, 0, "W"), from(0, 1, "W")], day: 31, label: "Final" },
				{
					slots: [from(0, 0, "L"), from(0, 1, "L")],
					day: 31,
					label: "3rd place",
				},
			],
		],
	};
	// (As postseason.ts fills the slots once the first games are in.)
	event.rounds[1]![0]!.slots = [slot(1, 1), slot(3, 3)];
	event.rounds[1]![1]!.slots = [slot(4, 4), slot(2, 2)];
	const eventRow = collegePlayoffRow(event, SEASON, () => 0);
	assert.strictEqual(eventRow.season, collegePlayoffKey(SEASON, 1003));
	assert.deepStrictEqual(
		eventRow.series.map((round) =>
			round.map((m) => [m.home.tid, m.away?.tid, m.home.pts]),
		),
		[
			[
				[schoolTid(1), schoolTid(4), 80],
				[schoolTid(2), schoolTid(3), 60],
			],
			[[schoolTid(1), schoolTid(3), undefined]],
		],
	);
});

const proRow = (season: number): PlayoffSeries => ({
	season,
	currentRound: 0,
	series: [[{ home: { tid: 0, cid: 0, seed: 1, won: 0 } }]],
});

test("pro reads see the pros' seasons, college reads a season's tournaments", async () => {
	const rows = legacyCollegePlayoffRows({
		schoolSeasons: nationalRows(SEASON - 1),
		games: [],
		confs: [],
		nationalName: "National Tournament",
		secondName: "Invitational",
		postseason: undefined,
		hasRows: () => false,
	});
	assert.strictEqual(rows.length, 1);
	await idb.league.put("playoffSeries", proRow(SEASON - 1));
	await idb.league.put("playoffSeries", rows[0]!);
	await idb.cache.playoffSeries.put(proRow(SEASON));
	await idb.cache.playoffSeries.put({
		...rows[0]!,
		season: collegePlayoffKey(SEASON, 0),
		college: { ...rows[0]!.college, season: SEASON },
	});

	assert.deepStrictEqual(
		(await idb.merged.playoffSeries.getAll()).map((r) => r.season).sort(),
		[SEASON - 1, SEASON],
	);
	assert.strictEqual(
		(await idb.merged.playoffSeries.get(SEASON))?.season,
		SEASON,
	);
	assert.deepStrictEqual(
		(await idb.merged.playoffSeries.getCollege(SEASON - 1)).map(
			(r) => r.college.season,
		),
		[SEASON - 1],
	);
	assert.strictEqual(
		(await idb.merged.playoffSeries.getAllCollege()).length,
		2,
	);
});

test("version 98 puts an older build's tournaments into playoffSeries; checkpoints too", async () => {
	const lid = 98;
	const old = await openDB(`league${lid}`, 97, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			const ts = db.createObjectStore("teamSeasons", {
				keyPath: "rid",
				autoIncrement: true,
			});
			ts.createIndex("season, tid", ["season", "tid"], { unique: true });
			ts.createIndex("tid, season", ["tid", "season"], { unique: true });
			db.createObjectStore("playoffSeries", { keyPath: "season" });
			db.createObjectStore("games", { keyPath: "gid" });
		},
	});
	await old.put("gameAttributes", { key: "collegeLevel", value: true });
	await old.put("gameAttributes", {
		key: "collegeTourneyName",
		value: "Big Dance",
	});
	for (const row of nationalRows(SEASON - 1)) {
		await old.put("teamSeasons", row);
	}
	await old.put("playoffSeries", proRow(SEASON - 1));
	old.close();

	const db = await connectLeague(lid);
	const rows: any[] = await db.getAll("playoffSeries");
	assert.deepStrictEqual(
		rows.map((r) => [r.season, r.college?.name]),
		[
			[SEASON - 1, undefined],
			[collegePlayoffKey(SEASON - 1, 0), "Big Dance"],
		],
	);
	db.close();

	// A checkpoint from an older build: the same rows, once.
	const stores: Record<string, unknown[]> = {
		gameAttributes: [{ key: "collegeTourneyName", value: "Big Dance" }],
		teamSeasons: nationalRows(SEASON - 1),
		playoffSeries: [proRow(SEASON - 1)],
	};
	upgradeLegacySnapshotStores(stores);
	assert.deepStrictEqual(
		(stores.playoffSeries as any[]).map((r) => r.season),
		[SEASON - 1, collegePlayoffKey(SEASON - 1, 0)],
	);
	upgradeLegacySnapshotStores(stores);
	assert.strictEqual(stores.playoffSeries!.length, 2);
});

test("version 99: the season being played gets its rows again from the old working copy, with the events' placing games", async () => {
	const lid = 99;
	const gid0 = SEASON * 100000 + 90000;
	const slot = (sid: number, seed: number) => ({ sid, seed });
	// An older build mid-event: the first round played, the final and the
	// 3rd place game scheduled; and a game it had made that no row holds.
	const postseason = {
		season: SEASON,
		nextGid: gid0 + 6,
		brackets: [
			{
				id: "event-0",
				kind: "event",
				name: "Harbor Lights Classic",
				rounds: [
					[
						{
							slots: [slot(1, 1), slot(4, 4)],
							day: 33,
							gid: gid0,
							winner: 1,
							pts: [80, 70],
						},
						{
							slots: [slot(2, 2), slot(3, 3)],
							day: 33,
							gid: gid0 + 1,
							winner: 3,
							pts: [60, 61],
						},
					],
					[
						{ slots: [slot(1, 1), slot(3, 3)], day: 34, gid: gid0 + 2 },
						{ slots: [slot(4, 4), slot(2, 2)], day: 34, gid: gid0 + 3 },
					],
				],
			},
		],
	};
	const schedule = [
		{ gid: gid0 + 2, day: 34, homeTid: schoolTid(1), awayTid: schoolTid(3) },
		{ gid: gid0 + 3, day: 34, homeTid: schoolTid(2), awayTid: schoolTid(4) },
		{ gid: gid0 + 5, day: 40, homeTid: schoolTid(5), awayTid: schoolTid(6) },
		{ gid: SEASON * 100000 + 7, day: 50, homeTid: schoolTid(7), awayTid: schoolTid(8) },
	];
	const check = (rows: any[], gids: number[]) => {
		const row = rows.find((r) => r.college?.kind === "event");
		assert.strictEqual(row.college.firstDay, 33);
		assert.deepStrictEqual(
			row.series.map((round: any[]) =>
				round.map((m) => [m.home.tid, m.away.tid, m.gids?.[0]]),
			),
			[
				[
					[schoolTid(1), schoolTid(4), gid0],
					[schoolTid(2), schoolTid(3), gid0 + 1],
				],
				[[schoolTid(1), schoolTid(3), gid0 + 2]],
			],
		);
		assert.deepStrictEqual(
			row.college.placing.map((round: any[]) =>
				round.map((m) => [m.home.tid, m.away.tid, m.gids?.[0]]),
			),
			[[], [[schoolTid(4), schoolTid(2), gid0 + 3]]],
		);
		// The game no row holds is taken off, to be made again.
		assert.deepStrictEqual(gids.sort(), [
			SEASON * 100000 + 7,
			gid0 + 2,
			gid0 + 3,
		]);
	};

	const old = await openDB(`league${lid}`, 98, {
		upgrade(db) {
			db.createObjectStore("gameAttributes", { keyPath: "key" });
			db.createObjectStore("playoffSeries", { keyPath: "season" });
			db.createObjectStore("schedule", { keyPath: "gid" });
			db.createObjectStore("schools", { keyPath: "sid" });
		},
	});
	await old.put("gameAttributes", { key: "collegeLevel", value: true });
	await old.put("gameAttributes", {
		key: "collegePostseason",
		value: postseason,
	});
	for (const game of schedule) {
		await old.put("schedule", game);
	}
	// The row the older build wrote (no placing games).
	await old.put(
		"playoffSeries",
		collegePlayoffRow(
			{ ...(postseason.brackets[0] as CollegeBracket), id: "event-0" },
			SEASON,
			() => 0,
		),
	);
	old.close();

	const db = await connectLeague(lid);
	check(
		await db.getAll("playoffSeries"),
		(await db.getAllKeys("schedule")) as number[],
	);
	assert.isUndefined(await db.get("gameAttributes", "collegePostseason"));
	db.close();

	// A checkpoint from an older build: the same.
	const stores: Record<string, unknown[]> = {
		gameAttributes: [
			{ key: "collegeLevel", value: true },
			{ key: "collegePostseason", value: postseason },
		],
		schedule: [...schedule],
		playoffSeries: [],
	};
	upgradeLegacySnapshotStores(stores);
	check(
		stores.playoffSeries!,
		(stores.schedule as any[]).map((game) => game.gid),
	);
	assert.isFalse(
		(stores.gameAttributes as any[]).some(
			(row) => row.key === "collegePostseason",
		),
	);
});
