import { assert, beforeAll, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../test/helpers.ts";
import { player, team } from "../core/index.ts";
import { g, helpers } from "../util/index.ts";
import { changeTracker } from "./changeTracker.ts";
import { idb } from "./index.ts";
import { DEFAULT_LEVEL } from "../../common/budgetLevels.ts";

describe("get", () => {
	beforeAll(async () => {
		resetG();

		await resetCache({
			players: [
				player.generate(g.get("userTid"), 30, 2017, true, DEFAULT_LEVEL),
			],
		});
	});
	beforeEach(() => {
		idb.cache._status = "full";
	});

	test("retrieve an object", async () => {
		const p = (await idb.cache.players.getAll())[0];
		assert(p);
		const p2 = await idb.cache.players.get(p.pid);
		assert(p2);
		assert.strictEqual(p.pid, p2.pid);
	});

	test("return undefined for invalid ID", async () => {
		const p = await idb.cache.players.get(-1);
		assert.strictEqual(p, undefined);
	});

	test("wait until filling complete before resolving query", async () => {
		const p = (await idb.cache.players.getAll())[0];
		assert(p);

		idb.cache._status = "filling";
		let setTimeoutCalled = false;
		setTimeout(() => {
			setTimeoutCalled = true;
			idb.cache._setStatus("full");
		}, 100);

		const p2 = await idb.cache.players.get(p.pid);
		assert(p2);
		assert(setTimeoutCalled);
		assert.strictEqual(idb.cache._status, "full");
		assert.strictEqual(p.pid, p2.pid);
	});
});

describe("flush", () => {
	beforeEach(async () => {
		await resetCache({}, { stubFlush: false });
	});

	const mockLeague = ({
		failPut,
		failTransaction,
	}: {
		failPut?: boolean;
		failTransaction?: boolean;
	}) => {
		const { promise, resolve, reject } = Promise.withResolvers<void>();

		const info = {
			aborted: false,
			deletes: [] as number[],
			puts: [] as any[],

			// Allow us to reject the transaction done promise whenever we want, otherwise if !failTransaction just resolve immediately
			rejectDone: reject,
		};

		if (!failTransaction) {
			resolve();
		}

		idb.cache._db = {
			transaction: () => ({
				abort: () => {
					info.aborted = true;
				},
				done: promise,
				objectStore: () => ({
					delete: (id: number) => {
						info.deletes.push(id);
					},
					put: (record: any) => {
						if (failPut) {
							throw new Error("Put failed");
						}
						info.puts.push(record);
					},
				}),
			}),
		} as any;

		return info;
	};

	const getError = (promise: Promise<unknown>) =>
		promise.then(
			() => undefined,
			(error: Error) => error,
		);

	test("restore pending writes if the transaction fails", async () => {
		await idb.cache.messages.delete(1);
		await idb.cache.messages.put({ mid: 2 } as any);

		const info = mockLeague({ failTransaction: true });
		const errorPromise = getError(idb.cache.flush());
		info.rejectDone(new Error("Transaction failed"));
		const error = await errorPromise;
		assert.strictEqual(error?.message, "Transaction failed");

		assert(idb.cache.dirty);
		assert.deepStrictEqual([...idb.cache._deletes.messages], [1]);
		assert.deepStrictEqual([...idb.cache._dirtyRecords.messages], [2]);

		// Retry succeeds
		const info2 = mockLeague({});
		await idb.cache.flush();
		assert.deepStrictEqual(info2.deletes, [1]);
		assert.deepStrictEqual(
			info2.puts.map((record) => record.mid),
			[2],
		);
		assert(!idb.cache.dirty);
		assert.strictEqual(idb.cache._deletes.messages.size, 0);
		assert.strictEqual(idb.cache._dirtyRecords.messages.size, 0);
	});

	test("held writes: nothing saved and no refill until the hold ends, then both", async () => {
		await idb.cache.messages.put({ mid: 7 } as any);
		const info = mockLeague({});
		idb.cache.holdWrites();
		try {
			await idb.cache.flush();
			assert.deepStrictEqual(info.puts, []);
			assert(idb.cache.dirty);
			// A refill asked for meanwhile keeps memory as it is. (The real
			// one: the test cache's own is stubbed.)
			await Object.getPrototypeOf(idb.cache).fill.call(idb.cache, 2030);
			assert.strictEqual(idb.cache._status, "full");
			assert.deepStrictEqual([...idb.cache._dirtyRecords.messages], [7]);
			// Not yet: still held.
			await idb.cache.fillHeldBack();
			assert.deepStrictEqual(info.puts, []);
		} finally {
			idb.cache.releaseWrites();
		}
		const fills: unknown[] = [];
		const fill = idb.cache.fill;
		idb.cache.fill = (async (season?: number) => {
			fills.push(season);
		}) as any;
		try {
			await idb.cache.fillHeldBack();
			assert.deepStrictEqual(
				info.puts.map((record) => record.mid),
				[7],
			);
			assert.deepStrictEqual(fills, [2030]);
			// Once.
			await idb.cache.fillHeldBack();
			assert.deepStrictEqual(fills, [2030]);
		} finally {
			idb.cache.fill = fill;
		}
	});

	test("an online league's changes are saved once they are queued for its room, not before", async () => {
		changeTracker.reset();
		changeTracker.enable();
		changeTracker.setCanary(true);
		try {
			const info = mockLeague({});
			await changeTracker.runCaptured(async () => {
				await idb.cache.messages.put({ mid: 7 } as any);
			});
			assert.isFalse(await idb.cache.flush());
			// On its way from here to the queue: in neither.
			changeTracker.beginQueue();
			assert.lengthOf(changeTracker.drain(), 1);
			assert.isFalse(await idb.cache.flush());
			assert.deepStrictEqual(info.puts, []);
			assert(idb.cache.dirty);
			changeTracker.endQueue();
			assert.isTrue(await idb.cache.flush());
			assert.deepStrictEqual(
				info.puts.map((record) => record.mid),
				[7],
			);
			// A league of one's own has no room to wait for.
			changeTracker.setCanary(false);
			await changeTracker.runCaptured(async () => {
				await idb.cache.messages.put({ mid: 8 } as any);
			});
			assert.isTrue(await idb.cache.flush());
			assert.lengthOf(info.puts, 2);
		} finally {
			changeTracker.setCanary(false);
			changeTracker.disable();
			changeTracker.reset();
		}
	});

	test("nothing is called saved while it is still being saved", async () => {
		await idb.cache.messages.put({ mid: 1 } as any);
		const slow = mockLeague({ failTransaction: true });
		const first = getError(idb.cache.flush());
		assert.lengthOf(slow.puts, 1);

		const rest = mockLeague({});
		let saved: boolean | undefined;
		const second = idb.cache.flush().then((value) => {
			saved = value;
		});
		await new Promise((resolve) => {
			setTimeout(resolve, 20);
		});
		assert.isUndefined(saved);

		// The first never got there: the second saves it.
		slow.rejectDone(new Error("Transaction failed"));
		assert.strictEqual((await first)?.message, "Transaction failed");
		await second;
		assert.isTrue(saved);
		assert.deepStrictEqual(
			rest.puts.map((record) => record.mid),
			[1],
		);
		assert.isFalse(idb.cache.dirty);
	});

	test("keep writes that happen while a failing transaction is pending", async () => {
		await idb.cache.messages.put({ mid: 1 } as any);

		const info = mockLeague({ failTransaction: true });
		const errorPromise = getError(idb.cache.flush());

		// While the transaction is pending, delete the record being saved and add a new one
		await idb.cache.messages.delete(1);
		await idb.cache.messages.put({ mid: 2 } as any);

		info.rejectDone(new Error("Transaction failed"));
		await errorPromise;

		assert.deepStrictEqual([...idb.cache._deletes.messages], [1]);
		assert.deepStrictEqual(
			[...idb.cache._dirtyRecords.messages].sort(),
			[1, 2],
		);

		// Retry deletes 1, and skips putting it because it's no longer in the cache
		const info2 = mockLeague({});
		await idb.cache.flush();
		assert.deepStrictEqual(info2.deletes, [1]);
		assert.deepStrictEqual(
			info2.puts.map((record) => record.mid),
			[2],
		);
	});

	test("abort transaction and restore pending writes if a put throws", async () => {
		await idb.cache.messages.delete(1);
		await idb.cache.messages.put({ mid: 2 } as any);

		const info = mockLeague({ failPut: true });
		const error = await getError(idb.cache.flush());
		assert.strictEqual(error?.message, "Put failed");
		assert(info.aborted);

		assert(idb.cache.dirty);
		assert.deepStrictEqual([...idb.cache._deletes.messages], [1]);
		assert.deepStrictEqual([...idb.cache._dirtyRecords.messages], [2]);
	});
});

describe("multiEntry index", () => {
	const getOwedPids = async (tid: number) => {
		const players = await idb.cache.players.indexGetAll(
			"playersByOwedByTid",
			tid,
		);
		return players.map((p) => p.pid).sort((a, b) => a - b);
	};

	beforeEach(async () => {
		resetG();

		const players = [0, 1, 2].map(() =>
			player.generate(g.get("userTid"), 30, 2017, true, DEFAULT_LEVEL),
		);
		players[0]!.owedByTids = [3, 5];
		players[1]!.owedByTids = [5];
		await resetCache({ players });
	});

	test("index a row under each value", async () => {
		assert.deepStrictEqual(await getOwedPids(3), [0]);
		assert.deepStrictEqual(await getOwedPids(5), [0, 1]);
		assert.deepStrictEqual(await getOwedPids(7), []);
	});

	test("index a row once if a value is repeated", async () => {
		const p = (await idb.cache.players.get(2))!;
		p.owedByTids = [7, 7];
		await idb.cache.players.put(p);
		assert.deepStrictEqual(await getOwedPids(7), [2]);
	});

	test("update when a value is added to a row in place", async () => {
		const p = (await idb.cache.players.get(1))!;
		p.owedByTids!.push(3);
		await idb.cache.players.put(p);
		assert.deepStrictEqual(await getOwedPids(3), [0, 1]);
	});

	test("update when a value is removed from a row in place", async () => {
		const p = (await idb.cache.players.get(0))!;
		p.owedByTids = [5];
		await idb.cache.players.put(p);
		assert.deepStrictEqual(await getOwedPids(3), []);
		assert.deepStrictEqual(await getOwedPids(5), [0, 1]);

		delete p.owedByTids;
		await idb.cache.players.put(p);
		assert.deepStrictEqual(await getOwedPids(5), [1]);
	});

	test("update when a row is replaced by a different object with no values", async () => {
		const p = (await idb.cache.players.get(0))!;
		const p2 = { ...p };
		delete p2.owedByTids;
		await idb.cache.players.put(p2);
		assert.deepStrictEqual(await getOwedPids(3), []);
		assert.deepStrictEqual(await getOwedPids(5), [1]);
	});

	test("don't return a row twice from a range query", async () => {
		const players = await idb.cache.players.indexGetAll(
			"playersByOwedByTid",
			[0, 10],
		);
		assert.deepStrictEqual(
			players.map((p) => p.pid).sort((a, b) => a - b),
			[0, 1],
		);
	});
});

describe("unique index", () => {
	beforeEach(async () => {
		resetG();

		const teamsDefault = helpers.getTeamsDefault();
		await resetCache({
			teamSeasons: [0, 1].map((tid) => team.genSeasonRow(teamsDefault[tid]!)),
		});
	});

	test("throw when adding a row with the same key as another row", async () => {
		const teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[0, g.get("season")],
		);
		assert(teamSeason);

		const { rid, ...duplicate } = teamSeason;

		let error;
		try {
			await idb.cache.teamSeasons.add(duplicate);
		} catch (error_) {
			error = error_;
		}
		assert(error instanceof Error);
		assert.match(error.message, /Duplicate key/);
		assert.strictEqual((await idb.cache.teamSeasons.getAll()).length, 2);
	});

	test("allow replacing a row with a new object with the same primary key", async () => {
		const teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[0, g.get("season")],
		);
		assert(teamSeason);

		await idb.cache.teamSeasons.put({ ...teamSeason, won: 5 });

		const teamSeason2 = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[0, g.get("season")],
		);
		assert.strictEqual(teamSeason2?.won, 5);
	});

	test("allow a key that another row had before it was changed in place", async () => {
		const teamSeason = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[0, g.get("season")],
		);
		assert(teamSeason);

		const { rid, ...newTeamSeason } = teamSeason;
		teamSeason.season -= 1;

		await idb.cache.teamSeasons.add(newTeamSeason);
		await idb.cache.teamSeasons.put(teamSeason);
		assert.strictEqual((await idb.cache.teamSeasons.getAll()).length, 3);
	});
});
