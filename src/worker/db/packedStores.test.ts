import "fake-indexeddb/auto";
import {
	afterAll,
	afterEach,
	assert,
	beforeEach,
	describe,
	test,
	vi,
} from "vitest";
import packedRows from "../../common/packedRow/packedRows.test.json" with { type: "json" };
import { COLLEGE_GID_MIN } from "../../common/college.ts";
import { isStoredPacked } from "../../common/packedRow/storedRow.ts";
import { g, local } from "../util/index.ts";
import Cache from "./Cache.ts";
import connectLeague from "./connectLeague.ts";
import { glimpse, isFolded } from "./foldedRows.ts";
import { idb } from "./index.ts";
import {
	aboutDatabase,
	databaseName,
	deleteLeagueDatabase,
	noteDatabase,
} from "./leagueDatabase.ts";
import { clearOldDatabase, moveLeague } from "./moveLeague.ts";
import { packAll } from "./packAway.ts";
import { asKept, connectionOf, rowsAsKept } from "./packedStores.ts";

const games: any[] = packedRows
	.map(({ row }) => row)
	.filter((row: any) => row.teams);
const replays: any[] = packedRows
	.map(({ row }) => row)
	.filter((row: any) => row.playByPlay);

const SEASON = 2030;
const copy = <T>(row: T): T => structuredClone(row);
const game = (gid: number, season: number): any => ({
	...copy(games[gid % games.length]),
	gid,
	season,
});
const replay = (gid: number): any => ({
	...copy(replays[gid % replays.length]),
	gid,
});

let lid = 5000;
const makeLeague = async (rows: { games?: any[]; replays?: any[] } = {}) => {
	lid += 1;
	const league: any = await connectLeague(lid);
	await league.put("gameAttributes", { key: "season", value: SEASON });
	// As a league from before had them.
	const plain: any = rowsAsKept(league);
	for (const row of rows.games ?? []) {
		await plain.put("games", copy(row));
	}
	for (const row of rows.replays ?? []) {
		await plain.put("liveGamePlayByPlay", copy(row));
	}
	return league;
};

// (Other tests share these databases, and count them.)
afterAll(async () => {
	idb.league?.close();
	for (const { name } of await indexedDB.databases()) {
		if (/^league5\d{3}(moved)?$/.test(name!)) {
			indexedDB.deleteDatabase(name!);
		}
	}
});

const packedIn = async (league: any, store: string) =>
	(await (rowsAsKept(league) as any).getAll(store))
		.filter(isStoredPacked)
		.map((row: any) => row.gid);

// The league as though it were open and nothing were going on.
const openQuietly = async (league: any) => {
	idb.league = league;
	const cache = new Cache();
	cache._db = league;
	cache._status = "full";
	cache._stopAutoFlush = false;
	idb.cache = cache;
	local.leagueLoaded = true;
	g.setWithoutSavingToDB("season", SEASON);
	return cache;
};

afterEach(() => {
	local.leagueLoaded = false;
});

describe("a league's connection", () => {
	test("without anybody to do it later, replays are packed as they're saved, box scores once their season is over", async () => {
		const league = await makeLeague();
		connectionOf(league).packBefore = SEASON;
		const now = game(1, SEASON);
		const old = game(2, SEASON - 1);
		const watched = replay(1);
		await league.put("games", copy(now));
		await league.add("games", copy(old));
		await league.put("liveGamePlayByPlay", copy(watched));

		assert.deepStrictEqual(await packedIn(league, "games"), [2]);
		assert.deepStrictEqual(await packedIn(league, "liveGamePlayByPlay"), [1]);

		assert.deepStrictEqual(copy(await league.get("games", 1)), now);
		assert.deepStrictEqual(copy(await league.get("games", 2)), old);
		assert.deepStrictEqual(
			copy(await league.get("liveGamePlayByPlay", 1)),
			watched,
		);
	});

	test("a packed row reads like any other", async () => {
		const row = game(3, 2027);
		const league = await makeLeague();
		connectionOf(league).packBefore = SEASON;
		await league.put("games", copy(row));

		const read = () => league.get("games", 3);
		assert.strictEqual(JSON.stringify(await read()), JSON.stringify(row));
		assert.deepStrictEqual(
			{ ...(await read()) }.teams[1].players,
			row.teams[1].players,
		);
		assert.deepStrictEqual(Object.keys(await read()), Object.keys(row));
		const { teams } = await read();
		assert.strictEqual(teams[0].pts, row.teams[0].pts);
		assert(isFolded(teams[0]));
		assert.deepStrictEqual(glimpse(teams[1], "players"), row.teams[1].players);
		assert(isFolded(teams[1]), "Looking at one doesn't open it");
		teams[0].players[0].name = "Somebody Else";
		assert(!isFolded(teams[1]), "They open together");
		assert.strictEqual(teams[0].players[0].name, "Somebody Else");
		teams[1].players = [];
		assert.deepStrictEqual(teams[1].players, []);
		assert.strictEqual(teams[0].players[0].name, "Somebody Else");
	});

	test("opened again and again: always whole, never somebody else's copy", async () => {
		const league = await makeLeague();
		const was = game(3, 2020);
		await league.put("games", copy(was));
		for (let i = 0; i < 3; i++) {
			const got = await league.get("games", 3);
			assert.deepStrictEqual(got, was);
			got.teams[0].players[0].pts = -5;
			got.teams[1].players.length = 0;
		}

		// Changed: never what it was.
		const now = copy(was);
		now.teams[0].players[0].pts += 1;
		await league.put("games", copy(now));
		assert.deepStrictEqual(await league.get("games", 3), now);
		await league.put("games", copy(was));
		assert.deepStrictEqual(await league.get("games", 3), was);
		league.close();
	});

	test("found by every index, one at a time or all at once", async () => {
		const rows = [1, 2, 3, 4, 5, 6].map((gid) => game(gid, 2024 + (gid % 3)));
		rows[2].noteBool = 1;
		rows[2].note = "The one with the comeback";
		const league = await makeLeague({ games: [rows[0], rows[3]] });
		connectionOf(league).packBefore = SEASON;
		for (const i of [1, 2, 4, 5]) {
			await league.put("games", copy(rows[i]));
		}
		assert.deepStrictEqual(await packedIn(league, "games"), [2, 3, 5, 6]);

		assert.deepStrictEqual(copy(await league.getAll("games")), rows);
		assert.deepStrictEqual(
			copy(await league.getAllFromIndex("games", "season", 2025)),
			rows.filter((row) => row.season === 2025),
		);
		assert.deepStrictEqual(
			copy(await league.getFromIndex("games", "noteBool", 1)),
			rows[2],
		);
		const { won, season } = rows[1];
		assert.include(
			(
				await league.getAllFromIndex("games", "won.tid, season", [
					won.tid,
					season,
				])
			).map((row: any) => row.gid),
			2,
		);

		const store = league.transaction("games").store;
		const seen: any[] = [];
		for await (const cursor of store.index("season").iterate(2026)) {
			seen.push(copy(cursor.value));
			assert.strictEqual(cursor.value, cursor.value);
		}
		assert.deepStrictEqual(
			seen,
			rows.filter((row) => row.season === 2026),
		);
		const keys: number[] = [];
		for await (const cursor of league.transaction("games").store) {
			keys.push(cursor.value.gid);
			if (cursor.key === 2) {
				cursor.continue(5);
			}
		}
		assert.deepStrictEqual(keys, [1, 2, 5, 6]);
		assert.deepStrictEqual(
			copy(await league.transaction("games").objectStore("games").getAll()),
			rows,
		);
	});

	test("changed through a cursor", async () => {
		const league = await makeLeague();
		connectionOf(league).packBefore = SEASON;
		await league.put("games", game(1, 2027));
		await league.put("games", game(2, 2027));
		const tx = league.transaction("games", "readwrite");
		let cursor = await tx.store.openCursor();
		while (cursor) {
			const row = cursor.value;
			row.teams[0].players[0].pts = 99;
			await cursor.update(row);
			cursor = await cursor.continue();
		}
		await tx.done;
		assert.deepStrictEqual(await packedIn(league, "games"), [1, 2]);
		for (const row of await league.getAll("games")) {
			assert.strictEqual(row.teams[0].players[0].pts, 99);
		}
	});

	test("a row that was packed already is kept as it is", async () => {
		const league = await makeLeague();
		const other = await makeLeague();
		const kept = asKept(league, "liveGamePlayByPlay", replay(4));
		assert(isStoredPacked(kept));
		await other.put("liveGamePlayByPlay", kept);
		assert.deepStrictEqual(
			copy(await other.get("liveGamePlayByPlay", 4)),
			replay(4),
		);
	});

	test("what can't be packed is saved as it is", async () => {
		const league = await makeLeague();
		const row = { ...replay(1), when: new Date(5) };
		await league.put("liveGamePlayByPlay", row);
		assert.deepStrictEqual(await packedIn(league, "liveGamePlayByPlay"), []);
		assert.deepStrictEqual(await league.get("liveGamePlayByPlay", 1), row);
	});

	test("a write that fails says so", async () => {
		const league = await makeLeague();
		await league.add("liveGamePlayByPlay", replay(1));
		let error: any;
		try {
			await league.add("liveGamePlayByPlay", replay(1));
		} catch (error_) {
			error = error_;
		}
		assert.strictEqual(error?.name, "ConstraintError");
	});
});

describe("a league from before", () => {
	const rows = {
		games: [
			game(1, SEASON - 3),
			game(2, SEASON - 3),
			game(3, SEASON - 1),
			game(4, SEASON),
			game(5, SEASON - 2),
		],
		replays: [1, 2, 3, 4].map(replay),
	};

	const holds = async (league: any) => {
		assert.deepStrictEqual(copy(await league.getAll("games")), rows.games);
		assert.deepStrictEqual(
			copy(await league.getAll("liveGamePlayByPlay")),
			rows.replays,
		);
	};

	test("is packed while nothing is going on", async () => {
		const league = await makeLeague(rows);
		const cache = await openQuietly(league);
		await holds(league);
		await packAll(cache);
		assert.deepStrictEqual(await packedIn(league, "games"), [1, 2, 3, 5]);
		assert.deepStrictEqual(
			await packedIn(league, "liveGamePlayByPlay"),
			[1, 2, 3, 4],
		);
		await holds(league);
		const about = await aboutDatabase(lid);
		assert.strictEqual(about.replaysThrough, Infinity);
		assert.strictEqual(about.gamesThrough, SEASON - 1);

		// A season on, the last one's are too
		g.setWithoutSavingToDB("season", SEASON + 1);
		await packAll(cache);
		assert.deepStrictEqual(await packedIn(league, "games"), [1, 2, 3, 4, 5]);
		await holds(league);
		league.close();
	});

	test("a new replay waits till nothing is going on", async () => {
		const league = await makeLeague(rows);
		let cache = await openQuietly(league);
		await packAll(cache);
		connectionOf(league).waiting = new Set();
		const now = [
			{ ...game(6, SEASON), playByPlay: undefined },
			{ ...game(COLLEGE_GID_MIN + 1, SEASON), playByPlay: undefined },
		];
		const saved = [replay(6), replay(COLLEGE_GID_MIN + 1)];
		for (const i of [0, 1]) {
			await league.put("games", copy(now[i]));
			await league.put("liveGamePlayByPlay", copy(saved[i]));
		}
		const packed = async () =>
			(await packedIn(league, "liveGamePlayByPlay")).filter(
				(gid: number) => gid >= 6,
			);
		const whole = async () => {
			for (const row of saved) {
				assert.deepStrictEqual(
					copy(await league.get("liveGamePlayByPlay", row.gid)),
					row,
				);
			}
		};
		assert.deepStrictEqual(await packed(), []);
		await whole();
		await packAll(cache);
		assert.deepStrictEqual(await packed(), [6, COLLEGE_GID_MIN + 1]);
		await whole();

		// Closed while one was waiting, and opened again a season later
		await league.put("liveGamePlayByPlay", copy(saved[0]));
		assert.deepStrictEqual(await packed(), [COLLEGE_GID_MIN + 1]);
		connectionOf(league).waiting = undefined;
		cache = await openQuietly(league);
		g.setWithoutSavingToDB("season", SEASON + 1);
		await packAll(cache);
		assert.deepStrictEqual(await packed(), [6, COLLEGE_GID_MIN + 1]);
		await whole();
		const { replaysBefore } = await aboutDatabase(lid);
		assert.strictEqual(replaysBefore, SEASON + 1);
		league.close();
	});

	test("stopped anywhere, it goes on from there", async () => {
		const league = await makeLeague(rows);
		const cache = await openQuietly(league);
		const all = rows.games.length - 1 + rows.replays.length;
		let packed = 0;
		for (let tries = 0; tries < 30 && packed < all; tries++) {
			// (Something else starts after the first row.)
			const league: any = idb.league;
			const raw: any = rowsAsKept(league);
			const transaction = raw.transaction;
			let writes = 0;
			connectionOf(league).db = new Proxy(raw, {
				get: (_, key) =>
					key === "transaction"
						? (...args: any[]) => {
								if (args[1] === "readwrite") {
									writes += 1;
									if (writes > 1) {
										cache._status = "saving" as any;
									}
								}
								return transaction.apply(raw, args);
							}
						: typeof raw[key] === "function"
							? raw[key].bind(raw)
							: raw[key],
			}) as any;
			await packAll(cache).catch(() => {});
			cache._status = "full";
			connectionOf(league).db = raw;
			await holds(league);
			const now =
				(await packedIn(league, "games")).length +
				(await packedIn(league, "liveGamePlayByPlay")).length;
			assert.isAtLeast(now, packed);
			packed = now;
		}
		assert.strictEqual(packed, all);
		league.close();
	});

	describe("moving to a new database", () => {
		let league: any;
		let cache: Cache;
		beforeEach(async () => {
			league = await makeLeague(rows);
			cache = await openQuietly(league);
			await league.put("teams", { tid: 0, region: "Here" });
			await packAll(cache);
		});

		const move = () => moveLeague({ cache, league, freed: 1, needed: true });

		test("takes everything along, and the league goes on", async () => {
			const oldName = await databaseName(lid);
			assert.strictEqual(await move(), true);
			assert.notStrictEqual(await databaseName(lid), oldName);
			await holds(league);
			await league.put("teams", { tid: 1, region: "There" });
			league.close();

			const again: any = await connectLeague(lid);
			await holds(again);
			assert.strictEqual((await again.getAll("teams")).length, 2);

			// The old one goes once it's been opened; an old game finds a newer one
			await clearOldDatabase(lid);
			assert.strictEqual((await aboutDatabase(lid)).old, undefined);
			const left = (await indexedDB.databases()).find(
				({ name }) => name === oldName,
			);
			assert.isAbove(left!.version!, 111);
			await holds(again);

			// And back, another time
			const cache2 = await openQuietly(again);
			assert.strictEqual(
				await moveLeague({
					cache: cache2,
					league: again,
					freed: 1,
					needed: true,
				}),
				true,
			);
			assert.strictEqual(await databaseName(lid), oldName);
			await holds(again);
			again.close();
			await clearOldDatabase(lid);

			await deleteLeagueDatabase(lid);
			assert.deepStrictEqual(
				(await indexedDB.databases()).filter(({ name }) =>
					name!.startsWith(`league${lid}`),
				),
				[],
			);
			assert.deepStrictEqual(await aboutDatabase(lid), {});
		});

		test("what is written meanwhile comes too", async () => {
			const raw: any = rowsAsKept(league);
			const getAll = raw.objectStoreNames;
			assert(getAll.length > 5);
			// (As it copies the last store, a sim is saved.)
			let wrote: Promise<unknown> | undefined;
			const transaction = raw.transaction.bind(raw);
			vi.spyOn(connectionOf(league), "db", "get").mockReturnValue(
				new Proxy(raw, {
					get: (_, key) =>
						key === "transaction"
							? (...args: any[]) => {
									const tx = transaction(...args);
									if (args[0] === "trade" && !wrote) {
										wrote = Promise.all([
											league.put("games", game(6, SEASON)),
											league.delete("games", 2),
											league.put("liveGamePlayByPlay", {
												...replay(1),
												chat: ["Late"],
											}),
											league.put("teams", { tid: 0, region: "Moved" }),
										]);
									}
									return tx;
								}
							: typeof raw[key] === "function"
								? raw[key].bind(raw)
								: raw[key],
				}) as any,
			);
			const { db } = connectionOf(league);
			vi.restoreAllMocks();
			connectionOf(league).db = db;
			assert.strictEqual(await move(), true);
			await wrote;
			assert(wrote);
			assert.deepStrictEqual(
				(await league.getAll("games")).map((row: any) => row.gid),
				[1, 3, 4, 5, 6],
			);
			assert.deepStrictEqual((await league.get("liveGamePlayByPlay", 1)).chat, [
				"Late",
			]);
			assert.strictEqual((await league.get("teams", 0)).region, "Moved");
			league.close();
		});

		test("fails, and the league is where it was", async () => {
			const name = await databaseName(lid);
			vi.spyOn(cache, "whileNotSaving").mockRejectedValue(new Error("Full"));
			let failed = false;
			try {
				await move();
			} catch {
				failed = true;
			}
			assert(failed);
			assert.strictEqual(await databaseName(lid), name);
			await holds(league);
			await league.put("teams", { tid: 3, region: "Still here" });
			assert.strictEqual(
				(await indexedDB.databases()).filter(({ name }) =>
					name!.startsWith(`league${lid}`),
				).length,
				1,
			);
			league.close();
			await noteDatabase(lid, undefined);
		});
	});
});
