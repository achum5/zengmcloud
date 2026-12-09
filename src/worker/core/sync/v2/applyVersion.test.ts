import { afterEach, assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../../test/helpers.ts";
import { g } from "../../../util/index.ts";
import { idb } from "../../../db/index.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { setApplyGuard } from "../applyGuard.ts";
import {
	applyCheckpointV2,
	applyVersionedChangeset,
	commitRun,
	dropPlayedScheduleRows,
	openRun,
	readAppliedVersion,
	stageVersion,
} from "./applyVersion.ts";
import { APPLIED_VERSION_KEY, type VersionedChangeset } from "./protocol.ts";

// The soundness core of v2: the data and the applied-version marker commit in
// the same transaction, so no kill at any moment can manufacture a marker
// that lies about the data. Every v1 wipe reduces to exactly that lie.

// In-memory league DB modeling IndexedDB transaction semantics across
// MULTIPLE stores: operations buffer, and a killed transaction applies
// NOTHING - not "everything before the kill".
const makeLeagueDb = (
	initial: Record<string, any[]>,
	killAfterPuts?: { store: string; puts: number },
) => {
	const stores = new Map<string, Map<any, any>>();
	const pkOf = (row: any) =>
		row.key ?? row.pid ?? row.tid ?? row.gid ?? row.rid ?? JSON.stringify(row);
	for (const [store, rows] of Object.entries(initial)) {
		const m = new Map();
		for (const row of rows) {
			m.set(pkOf(row), row);
		}
		stores.set(store, m);
	}
	const ensure = (store: string) => {
		if (!stores.has(store)) {
			stores.set(store, new Map());
		}
		return stores.get(store)!;
	};

	return {
		get: async (store: string, key: any) => stores.get(store)?.get(key),
		getAll: async (store: string) => [...(stores.get(store)?.values() ?? [])],
		transaction: (storeNames?: string | string[]) => {
			if (storeNames === undefined) {
				return { done: Promise.resolve() };
			}
			const buffered: {
				store: string;
				op: "clear" | "put" | "delete";
				row?: any;
				key?: any;
			}[] = [];
			const putCounts = new Map<string, number>();
			let killed = false;
			return {
				objectStore: (name: string) => ({
					clear: () => {
						buffered.push({ store: name, op: "clear" });
					},
					put: (row: any) => {
						const count = (putCounts.get(name) ?? 0) + 1;
						putCounts.set(name, count);
						if (
							killAfterPuts &&
							killAfterPuts.store === name &&
							count > killAfterPuts.puts
						) {
							killed = true;
							return;
						}
						buffered.push({ store: name, op: "put", row });
					},
					delete: (key: any) => {
						buffered.push({ store: name, op: "delete", key });
					},
				}),
				get done() {
					if (killed) {
						return Promise.reject(
							new Error("Attempt to write without an in-progress transaction"),
						);
					}
					for (const entry of buffered) {
						const target = ensure(entry.store);
						if (entry.op === "clear") {
							target.clear();
						} else if (entry.op === "put") {
							target.set(pkOf(entry.row), entry.row);
						} else {
							target.delete(entry.key);
						}
					}
					return Promise.resolve();
				},
			};
		},
	};
};

const stubCacheLifecycle = () => {
	const original = {
		flush: idb.cache.flush,
		fill: idb.cache.fill,
		discardForRestore: idb.cache.discardForRestore,
	};
	idb.cache.flush = async () => {};
	idb.cache.fill = (async () => {}) as any;
	idb.cache.discardForRestore = (() => {}) as any;
	return () => {
		idb.cache.flush = original.flush;
		idb.cache.fill = original.fill;
		idb.cache.discardForRestore = original.discardForRestore;
	};
};

const vcs = (
	version: number,
	changes: VersionedChangeset["changeset"]["changes"],
): VersionedChangeset => ({
	version,
	authorId: "author-1",
	action: "playMenu.day",
	changeset: { changes },
	at: 1,
});

const tradePut = (pid: number, tid: number) => ({
	store: "players" as any,
	id: pid,
	type: "put" as const,
	value: { pid, tid },
});

describe("applyVersionedChangeset", () => {
	let restoreCache: () => void;

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
		changeTracker.disable();
		changeTracker.reset();
	});

	afterEach(() => {
		restoreCache();
		setApplyGuard(undefined);
	});

	test("data and marker commit together, and the cache follows", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});

		const outcome = await applyVersionedChangeset(
			vcs(8, [tradePut(1, 2), tradePut(9, 2)]),
		);

		assert.strictEqual(outcome, "apply");
		assert.strictEqual(await readAppliedVersion(), 8);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.find((p: any) => p.pid === 1).tid, 2);
		assert.strictEqual(players.find((p: any) => p.pid === 9).tid, 2);
		// And the in-memory cache mirrors the committed truth.
		assert.strictEqual(((await idb.cache.players.get(1)) as any)?.tid, 2);
	});

	// FIELD BY FIELD (sync/fieldPaths.ts). A league mate's trade, captured
	// before a sim and published after it: it moves the player and leaves the
	// sim's games and injury on him.
	test("an ordinary edit with its fields leaves the rest of the record", async () => {
		(idb as any).league = makeLeagueDb({
			players: [
				{ pid: 1, tid: 5, injury: { gamesRemaining: 4 }, stats: [{ gp: 13 }] },
			],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const trade = {
			version: 8,
			authorId: "author-2",
			action: "main.proposeTrade",
			changeset: {
				changes: [
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: {
							pid: 1,
							tid: 2,
							injury: { gamesRemaining: 0 },
							stats: [{ gp: 10 }],
						},
						paths: [["tid"]],
					},
				],
			},
			at: 1,
		};
		assert.strictEqual(await applyVersionedChangeset(trade), "apply");
		const p = (await (idb as any).league.getAll("players"))[0];
		assert.strictEqual(p.tid, 2);
		assert.strictEqual(p.injury.gamesRemaining, 4);
		assert.strictEqual(p.stats[0].gp, 13);
	});

	test("a sim lands whole, as always", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5, extra: true }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const day = vcs(8, [{ ...tradePut(1, 5), paths: [["tid"]] } as any]);
		await applyVersionedChangeset(day);
		const p = (await (idb as any).league.getAll("players"))[0];
		assert.deepEqual(p, { pid: 1, tid: 5 });
	});

	// THE RACE. My trade waits to publish (the room was simming); the sim
	// arrives first. My trade stays on this device, and waits laid over the
	// sim - so what it publishes carries the sim's games too.
	test("our waiting edit stays on top of a sim, and waits laid over it", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2, stats: [{ gp: 10 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const ours = {
			id: "mine",
			authorId: "me",
			action: "main.proposeTrade",
			changeset: {
				changes: [
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: { pid: 1, tid: 2, stats: [{ gp: 10 }] },
						paths: [["tid"]],
					},
				],
			},
		};
		const saved: any[] = [];
		const day = vcs(8, [
			{
				store: "players" as any,
				id: 1,
				type: "put" as const,
				value: { pid: 1, tid: 5, stats: [{ gp: 13 }] },
			},
		]);
		await applyVersionedChangeset(day, undefined, {
			entries: [ours as any],
			save: async (entry) => {
				saved.push(entry);
			},
		});
		const p = (await (idb as any).league.getAll("players"))[0];
		assert.strictEqual(p.tid, 2, "our trade stands here");
		assert.strictEqual(p.stats[0].gp, 13, "with the sim's games");
		assert.strictEqual(saved.length, 1);
		const waiting = saved[0].changeset.changes[0];
		assert.strictEqual(waiting.value.tid, 2);
		assert.strictEqual(waiting.value.stats[0].gp, 13);
		assert.deepEqual(waiting.paths, [["tid"]]);
	});

	// The other order: our sim waits to publish, a league mate's trade
	// arrives first. The sim takes the trade into it, so publishing it whole
	// doesn't take the trade back.
	test("our waiting sim takes a league mate's edit into it", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 13 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const ours = {
			id: "sim",
			authorId: "me",
			action: "playMenu.day",
			changeset: {
				changes: [
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: { pid: 1, tid: 5, stats: [{ gp: 13 }] },
					},
				],
			},
		};
		const saved: any[] = [];
		const trade = {
			version: 8,
			authorId: "author-2",
			action: "main.proposeTrade",
			changeset: {
				changes: [
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: { pid: 1, tid: 2, stats: [{ gp: 10 }] },
						paths: [["tid"]],
					},
				],
			},
			at: 1,
		};
		await applyVersionedChangeset(trade, undefined, {
			entries: [ours as any],
			save: async (entry) => {
				saved.push(entry);
			},
		});
		const p = (await (idb as any).league.getAll("players"))[0];
		assert.strictEqual(p.tid, 2);
		assert.strictEqual(p.stats[0].gp, 13);
		const waiting = saved[0].changeset.changes[0];
		assert.strictEqual(waiting.value.tid, 2);
		assert.strictEqual(waiting.value.stats[0].gp, 13);
	});

	test("a device with no marker starts at 0 and applies version 1", async () => {
		(idb as any).league = makeLeagueDb({ players: [] });
		assert.strictEqual(await readAppliedVersion(), 0);
		const outcome = await applyVersionedChangeset(vcs(1, [tradePut(1, 0)]));
		assert.strictEqual(outcome, "apply");
		assert.strictEqual(await readAppliedVersion(), 1);
	});

	test("a duplicate is skipped without touching anything", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 8 }],
		});
		const outcome = await applyVersionedChangeset(vcs(8, [tradePut(1, 2)]));
		assert.strictEqual(outcome, "duplicate");
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(
			players[0].tid,
			5,
			"a duplicate must not rewrite records",
		);
	});

	// THE MISSED-DAY FORK, MADE UNREPRESENTABLE. v1 applied day 12 over a
	// skipped day 11; v2 cannot construct that state.
	test("a gap refuses, applies nothing, and moves no marker", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 8 }],
		});
		const outcome = await applyVersionedChangeset(vcs(10, [tradePut(1, 2)]));
		assert.strictEqual(outcome, "gap");
		assert.strictEqual(await readAppliedVersion(), 8);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players[0].tid, 5);
	});

	// THE KILL. iOS backgrounds the app mid-write: v1's separated writes
	// manufactured a marker that lied about the data. Here both roll back.
	test("a kill mid-apply rolls back data AND marker together", async () => {
		(idb as any).league = makeLeagueDb(
			{
				players: [
					{ pid: 1, tid: 5 },
					{ pid: 2, tid: 5 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 8 }],
			},
			// Dies after one players put - before the marker put ever runs.
			{ store: "players", puts: 1 },
		);

		let threw = false;
		try {
			await applyVersionedChangeset(vcs(9, [tradePut(1, 2), tradePut(2, 2)]));
		} catch {
			threw = true;
		}

		assert.ok(threw);
		assert.strictEqual(
			await readAppliedVersion(),
			8,
			"the marker must still say 8 - a marker at 9 over version-8 data is the lie every v1 wipe was made of",
		);
		const players = await (idb as any).league.getAll("players");
		assert.deepStrictEqual(
			players.map((p: any) => p.tid),
			[5, 5],
			"and the data must still be version 8's, whole",
		);
	});

	test("the wrong league is refused before anything is read or written", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 8 }],
		});
		setApplyGuard(() => false);
		let threw = false;
		try {
			await applyVersionedChangeset(vcs(9, [tradePut(1, 2)]));
		} catch {
			threw = true;
		}
		assert.ok(threw);
		assert.strictEqual(await readAppliedVersion(), 8);
	});

	test("deletes ride in the same transaction as puts and the marker", async () => {
		(idb as any).league = makeLeagueDb({
			negotiations: [{ pid: 55 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 3 }],
		});
		const outcome = await applyVersionedChangeset(
			vcs(4, [
				{
					store: "negotiations" as any,
					id: 55,
					type: "delete",
					value: undefined,
				},
			]),
		);
		assert.strictEqual(outcome, "apply");
		assert.deepStrictEqual(
			await (idb as any).league.getAll("negotiations"),
			[],
		);
		assert.strictEqual(await readAppliedVersion(), 4);
	});

	// A sim's player sent as what changed (fieldPaths.ts PatchSet) lands as
	// the whole record, built from this device's copy.
	test("a patch lands whole, built from this device's copy", async () => {
		(idb as any).league = makeLeagueDb({
			players: [
				{ pid: 1, tid: 5, injury: { gamesRemaining: 0 }, stats: [{ gp: 10 }] },
			],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const day = vcs(8, [
			{
				store: "players" as any,
				id: 1,
				type: "put" as const,
				value: undefined,
				patch: [
					[["stats", 0, "gp"], 11],
					[["injury", "gamesRemaining"], 2],
				],
			},
		]);
		assert.strictEqual(await applyVersionedChangeset(day), "apply");
		const p = (await (idb as any).league.getAll("players"))[0];
		assert.deepEqual(p, {
			pid: 1,
			tid: 5,
			injury: { gamesRemaining: 2 },
			stats: [{ gp: 11 }],
		});
		// Whatever reads the version after the apply sees it whole too.
		assert.strictEqual((day.changeset.changes[0] as any).value.stats[0].gp, 11);
		assert.isUndefined((day.changeset.changes[0] as any).patch);
	});

	test("a patch with nothing here to lay it on applies nothing", async () => {
		(idb as any).league = makeLeagueDb({
			players: [],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		let failed = false;
		try {
			await applyVersionedChangeset(
				vcs(8, [
					tradePut(9, 2),
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: undefined,
						patch: [[["tid"], 2]],
					},
				]),
			);
		} catch {
			failed = true;
		}
		assert.isTrue(failed);
		assert.strictEqual(await readAppliedVersion(), 7);
		assert.deepEqual(await (idb as any).league.getAll("players"), []);
	});

	// Our sim waits to go up as patches, and a version lands on one of its
	// players first: the patch was made from the copy before it, so ours goes
	// up whole.
	test("our waiting sim's patch goes whole when a version lands on it", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 13 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const ours = {
			id: "sim",
			authorId: "me",
			action: "playMenu.day",
			changeset: {
				changes: [
					{
						store: "players" as any,
						id: 1,
						type: "put" as const,
						value: { pid: 1, tid: 5, stats: [{ gp: 13 }] },
						patch: [[["stats", 0, "gp"], 13]],
					},
				],
			},
		};
		const saved: any[] = [];
		await applyVersionedChangeset(
			{
				version: 8,
				authorId: "author-2",
				action: "main.proposeTrade",
				changeset: {
					changes: [
						{
							store: "players" as any,
							id: 1,
							type: "put" as const,
							value: { pid: 1, tid: 2, stats: [{ gp: 10 }] },
							paths: [["tid"]],
						},
					],
				},
				at: 1,
			},
			undefined,
			{
				entries: [ours as any],
				save: async (entry) => {
					saved.push(entry);
				},
			},
		);
		assert.strictEqual(saved.length, 1);
		const waiting = saved[0].changeset.changes[0];
		assert.isUndefined(waiting.patch);
		assert.strictEqual(waiting.value.tid, 2);
	});
});

// A catch-up writes the versions already here as one run: one transaction,
// each record once at its last value, the marker at the run's last version.
describe("a run of versions", () => {
	let restoreCache: () => void;

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
		changeTracker.disable();
		changeTracker.reset();
	});

	afterEach(() => {
		restoreCache();
		setApplyGuard(undefined);
	});

	const gpPatch = (gp: number) => ({
		store: "players" as any,
		id: 1,
		type: "put" as const,
		value: undefined,
		patch: [[["stats", 0, "gp"], gp]] as any,
	});

	// Counts the transactions and the puts each one issues.
	const counting = (db: any) => {
		const puts: number[] = [];
		const transaction = db.transaction;
		db.transaction = (stores?: string | string[]) => {
			const tx = transaction(stores);
			if (stores === undefined) {
				return tx;
			}
			puts.push(0);
			const at = puts.length - 1;
			const objectStore = tx.objectStore;
			tx.objectStore = (name: string) => {
				const os = objectStore(name);
				const put = os.put;
				os.put = (row: any) => {
					puts[at]! += 1;
					return put(row);
				};
				return os;
			};
			return tx;
		};
		return puts;
	};

	test("one transaction, each record once at its last value, the marker last", async () => {
		const db = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 10 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		(idb as any).league = db;
		const puts = counting(db);
		const run = await openRun();
		assert.strictEqual(await stageVersion(run, vcs(8, [gpPatch(11)])), "apply");
		assert.strictEqual(
			await stageVersion(run, vcs(9, [gpPatch(12), tradePut(9, 3)])),
			"apply",
		);
		assert.strictEqual(
			await stageVersion(
				run,
				vcs(10, [
					gpPatch(13),
					{ store: "players" as any, id: 9, type: "delete" as const },
				]),
			),
			"apply",
		);
		// Nothing written until the run is.
		assert.strictEqual(await readAppliedVersion(), 7);
		assert.deepEqual(puts, []);

		await commitRun(run);
		assert.strictEqual(await readAppliedVersion(), 10);
		// Player 1 once, the marker: one transaction.
		assert.deepEqual(puts, [2]);
		const players = await db.getAll("players");
		assert.deepEqual(players, [{ pid: 1, tid: 5, stats: [{ gp: 13 }] }]);
		assert.strictEqual(
			((await idb.cache.players.get(1)) as any)?.stats[0].gp,
			13,
		);
		assert.isUndefined(await idb.cache.players.get(9));
	});

	test("a run never written leaves the device where it was", async () => {
		const db = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 10 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		(idb as any).league = db;
		const run = await openRun();
		await stageVersion(run, vcs(8, [gpPatch(11)]));
		await stageVersion(run, vcs(9, [gpPatch(12)]));
		assert.strictEqual(await readAppliedVersion(), 7);
		assert.deepEqual(await db.getAll("players"), [
			{ pid: 1, tid: 5, stats: [{ gp: 10 }] },
		]);
		// The next run starts from the marker and lands them for real.
		const again = await openRun();
		assert.strictEqual(again.next, 8);
	});

	test("a version that fails adds nothing; the ones before it are still written", async () => {
		const db = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 10 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		(idb as any).league = db;
		const run = await openRun();
		await stageVersion(run, vcs(8, [gpPatch(11)]));
		let failed = false;
		try {
			await stageVersion(
				run,
				vcs(9, [
					gpPatch(12),
					{
						store: "players" as any,
						id: 4,
						type: "put" as const,
						value: undefined,
						patch: [[["tid"], 2]] as any,
					},
				]),
			);
		} catch {
			failed = true;
		}
		assert.isTrue(failed);
		await commitRun(run);
		assert.strictEqual(await readAppliedVersion(), 8);
		assert.strictEqual((await db.get("players", 1)).stats[0].gp, 11);
	});

	test("a version out of order is declined, and the run keeps what it has", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5, stats: [{ gp: 10 }] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const run = await openRun();
		await stageVersion(run, vcs(8, [gpPatch(11)]));
		assert.strictEqual(await stageVersion(run, vcs(10, [gpPatch(12)])), "gap");
		assert.strictEqual(
			await stageVersion(run, vcs(8, [gpPatch(12)])),
			"duplicate",
		);
		await commitRun(run);
		assert.strictEqual(await readAppliedVersion(), 8);
	});

	test("a game saved earlier in the run counts as played for a later schedule row", async () => {
		const db = makeLeagueDb({
			schedule: [{ gid: 5, day: 3 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		(idb as any).league = db;
		const run = await openRun();
		await stageVersion(
			run,
			vcs(8, [
				{
					store: "games" as any,
					id: 5,
					type: "put" as const,
					value: { gid: 5 },
				},
				{ store: "schedule" as any, id: 5, type: "delete" as const },
			]),
		);
		await stageVersion(
			run,
			vcs(9, [
				{
					store: "schedule" as any,
					id: 5,
					type: "put" as const,
					value: { gid: 5, day: 3 },
				},
			]),
		);
		await commitRun(run);
		assert.deepEqual(await db.getAll("schedule"), []);
	});

	test("rows written by the apply are not owed to the database again", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 2, tid: 1 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		// A write of this device's own, still owed.
		await idb.cache.players.put({ pid: 2, tid: 1, note: "mine" } as any);
		(idb.cache as any)._dirtyRecords.players.clear();
		(idb.cache as any)._dirtyRecords.players.add(2);

		await applyVersionedChangeset(vcs(8, [tradePut(1, 3), tradePut(2, 4)]));
		const owed = (idb.cache as any)._dirtyRecords.players as Set<number>;
		assert.isFalse(owed.has(1));
		// (Still owed: written again, with what the version left.)
		assert.isTrue(owed.has(2));
		assert.strictEqual(((await idb.cache.players.get(2)) as any).tid, 4);
	});

	test("a flush that started during the apply leaves its rows owed", async () => {
		(idb as any).league = makeLeagueDb({
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const db = (idb as any).league;
		const transaction = db.transaction;
		db.transaction = (stores?: string | string[]) => {
			const tx = transaction(stores);
			if (stores !== undefined) {
				(idb.cache as any)._flushesStarted += 1;
			}
			return tx;
		};
		await applyVersionedChangeset(vcs(8, [tradePut(1, 3)]));
		assert.isTrue((idb.cache as any)._dirtyRecords.players.has(1));
	});
});

describe("applyCheckpointV2", () => {
	let restoreCache: () => void;

	const checkpointPayload = () => ({
		version: 1,
		stores: {
			players: [
				{ pid: 1, tid: 0 },
				{ pid: 2, tid: 0 },
				{ pid: 3, tid: 0 },
				{ pid: 4, tid: 0 },
				{ pid: 5, tid: 0 },
			],
			teams: [{ tid: 0 }],
			gameAttributes: [
				{ key: "season", value: 2006 },
				{ key: "phase", value: 1 },
			],
		},
	});

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
	});

	afterEach(() => {
		restoreCache();
	});

	test("a good checkpoint lands, and the marker is written last", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 99, tid: 3 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 2 }],
		});

		await applyCheckpointV2(checkpointPayload(), 30);

		assert.strictEqual(await readAppliedVersion(), 30);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 5);
	});

	// A kill during the store replacement leaves the OLD marker, so the next
	// launch re-runs the whole checkpoint instead of trusting a half-restored
	// database. The marker only ever advances over a database that fully IS
	// the checkpoint.
	test("a kill mid-checkpoint leaves the marker behind, forcing a clean retry", async () => {
		(idb as any).league = makeLeagueDb(
			{
				players: [
					{ pid: 99, tid: 3 },
					{ pid: 98, tid: 3 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 2 }],
			},
			{ store: "players", puts: 2 },
		);

		let threw = false;
		try {
			await applyCheckpointV2(checkpointPayload(), 30);
		} catch {
			threw = true;
		}

		assert.ok(threw);
		assert.strictEqual(
			await readAppliedVersion(),
			2,
			"a marker at 30 over a half-restored database would be a lie; it must still say 2",
		);
	});

	test("a poisoned checkpoint is refused with everything untouched", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 99, tid: 3 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 2 }],
		});

		let message = "";
		try {
			await applyCheckpointV2(
				{
					version: 1,
					stores: {
						players: [{ pid: 1, tid: 0 }],
						teams: [{ tid: 0 }],
						gameAttributes: [
							{ key: "season", value: 2006 },
							{ key: "phase", value: 1 },
						],
					},
				},
				30,
			);
		} catch (error) {
			message = (error as Error).message;
		}

		assert.match(message, /rosters stripped/);
		assert.strictEqual(await readAppliedVersion(), 2);
		assert.strictEqual(
			((await (idb as any).league.getAll("players")) as any[]).length,
			1,
		);
	});
});

// A played game never goes back on the schedule. In the playoffs a sim
// rewrites the whole schedule from its own device's knowledge, so a later
// version can carry a row for a game already played - seen in the field as a
// Mavs-Clippers game listed upcoming right under its own final score.
describe("a played game's schedule row", () => {
	let restoreCache: () => void;

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
		changeTracker.disable();
		changeTracker.reset();
	});

	afterEach(() => {
		restoreCache();
		setApplyGuard(undefined);
	});

	const scheduleRow = (gid: number) => ({
		store: "schedule" as any,
		id: gid,
		type: "put" as const,
		value: { gid, day: 104, homeTid: 6, awayTid: 12 },
	});

	test("is refused when the game is already saved here", async () => {
		(idb as any).league = makeLeagueDb({
			games: [{ gid: 40, season: 2006 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const outcome = await applyVersionedChangeset(
			vcs(8, [scheduleRow(40), scheduleRow(41), tradePut(1, 2)]),
		);
		assert.strictEqual(outcome, "apply");
		assert.strictEqual(await readAppliedVersion(), 8);
		const schedule = await (idb as any).league.getAll("schedule");
		assert.deepStrictEqual(
			schedule.map((row: any) => row.gid),
			[41],
			"the played game stays off the schedule; the unplayed one lands",
		);
		assert.strictEqual(await idb.cache.schedule.get(40), undefined);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players[0].tid, 2, "the rest of the version applies");
	});

	test("is refused when the game arrives in the same version", async () => {
		(idb as any).league = makeLeagueDb({
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		await applyVersionedChangeset(
			vcs(8, [
				{
					store: "games" as any,
					id: 40,
					type: "put" as const,
					value: { gid: 40, season: 2006 },
				},
				scheduleRow(40),
			]),
		);
		assert.deepStrictEqual(await (idb as any).league.getAll("schedule"), []);
	});

	test("one already on this device is dropped, and an unplayed one kept", async () => {
		await idb.cache.schedule.put({ gid: 40, day: 104 } as any);
		await idb.cache.schedule.put({ gid: 42, day: 104 } as any);
		await idb.cache.games.put({ gid: 40, season: 2006 } as any);
		assert.strictEqual(await dropPlayedScheduleRows(), 1);
		assert.deepStrictEqual(
			(await idb.cache.schedule.getAll()).map((row) => row.gid),
			[42],
		);
		assert.strictEqual(await dropPlayedScheduleRows(), 0);
	});
});
