import { afterEach, assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../../test/helpers.ts";
import { g, local } from "../../../util/index.ts";
import { idb } from "../../../db/index.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { setApplyGuard } from "../applyGuard.ts";
import { captureChangeset } from "../changeset.ts";
import {
	applyCheckpointV2,
	applyVersionedChangeset,
	commitRun,
	dropPlayedScheduleRows,
	landedInRoom,
	openRun,
	readAppliedVersion,
	stageVersion,
} from "./applyVersion.ts";
import { wireChange } from "./payloadParts.ts";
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
		row.key ??
		row.pid ??
		row.tid ??
		row.gid ??
		row.rid ??
		row.season ??
		JSON.stringify(row);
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
	idb.cache.flush = async () => true;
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

	// Undoing goes back to how the league was. A league mate's day never went
	// through this device's sim, so its trade could be undone after the games.
	test("what this device could undo is over once a league mate moves the league on", async () => {
		(idb as any).league = makeLeagueDb({
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const undone: string[] = [];
		const undoable = () => {
			const keys = new Map(
				(["advanceDay", "newPhase", "transaction"] as const).map((type) => [
					type,
					local.undoLog.add(async () => {
						undone.push(type);
						return true;
					}, [type]),
				]),
			);
			return async () => {
				undone.length = 0;
				for (const key of keys.values()) {
					await local.undoLog.undo(key);
				}
				return undone;
			};
		};
		let version = 0;
		const lands = async (action: string, store: string, value: any) => {
			const left = undoable();
			version += 1;
			await applyVersionedChangeset({
				version,
				authorId: "author-2",
				action,
				changeset: {
					changes: [
						{
							store: store as any,
							id: value.key ?? value.pid ?? value.gid ?? value.eid,
							type: "put",
							value,
						},
					],
				},
				at: 1,
			});
			return left();
		};
		assert.deepEqual(
			await lands("main.updatePlayingTime", "players", { pid: 1, tid: 2 }),
			["advanceDay", "newPhase", "transaction"],
		);
		assert.deepEqual(
			await lands("main.acceptContractNegotiation", "events", {
				eid: 1,
				type: "freeAgent",
			}),
			["advanceDay", "newPhase"],
		);
		assert.deepEqual(await lands("actions.simGame", "games", { gid: 1 }), [
			"newPhase",
			"transaction",
		]);
		assert.deepEqual(
			await lands("playMenu.day", "gameAttributes", {
				key: "daysLeft",
				value: 1,
			}),
			["newPhase", "transaction"],
		);
		assert.deepEqual(
			await lands("playMenu.untilDraft", "gameAttributes", {
				key: "phase",
				value: 5,
			}),
			["transaction"],
		);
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

	// Two devices each play a game at once. Ours waits to go up as patches when
	// theirs lands on the same players: ours is laid over it, here and in what
	// waits, and still goes up as what it changed - whole, it took their game's
	// stats and injuries back for everyone.
	const ourSim = (value: object, patch?: any) => ({
		id: "sim",
		authorId: "me",
		action: "playMenu.simGame",
		changeset: {
			changes: [
				{
					store: "players" as any,
					id: 1,
					type: "put" as const,
					value,
					...(patch ? { patch } : {}),
				},
			],
		},
	});
	const landOver = async (ours: any, ...theirs: any[]) => {
		const saved: any[] = [];
		const run = await openRun({
			entries: [ours],
			save: async (entry) => {
				saved.push(structuredClone(entry));
			},
		});
		for (const [i, change] of theirs.entries()) {
			await stageVersion(run, {
				...vcs(8 + i, [{ store: "players", id: 1, type: "put", ...change }]),
				action: "playMenu.simGame",
			});
		}
		await commitRun(run);
		return {
			here: (await (idb as any).league.getAll("players"))[0],
			waiting: (saved.at(-1) ?? ours).changeset.changes[0],
		};
	};

	test("our waiting game's patch is laid over another device's game", async () => {
		(idb as any).league = makeLeagueDb({
			players: [
				{ pid: 1, hurt: 0, stats: [{ gp: 13, per: 20 }] }, // (with ours)
			],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const patch = [[["stats", 0, "gp"], 13]];
		const { here, waiting } = await landOver(
			ourSim({ pid: 1, hurt: 0, stats: [{ gp: 13, per: 20 }] }, patch),
			{ patch: [[["hurt"], 4]] },
			{ patch: [[["stats", 0, "per"], 21]] },
		);
		assert.deepEqual(here, { pid: 1, hurt: 4, stats: [{ gp: 13, per: 21 }] });
		assert.deepEqual(waiting.value, here);
		assert.deepEqual(waiting.patch, patch);
	});

	test("one that goes up whole takes theirs into it", async () => {
		const whole = { pid: 1, hurt: 0, stats: [{ gp: 13, per: 20 }] };
		(idb as any).league = makeLeagueDb({
			players: [structuredClone(whole)],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const { here, waiting } = await landOver(ourSim(whole), {
			patch: [[["hurt"], 4]],
		});
		assert.deepEqual(here, { ...whole, hurt: 4 });
		assert.deepEqual(waiting.value, here);
	});

	// Ours goes up after theirs and replaces it in the room. Theirs landed here
	// all the same, and this device was left with a copy nobody else had.
	test("both whole: this device keeps what the room is about to have", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, hurt: 7 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const { here, waiting } = await landOver(ourSim({ pid: 1, hurt: 7 }), {
			value: { pid: 1, hurt: 3 },
		});
		assert.strictEqual(await readAppliedVersion(), 8);
		assert.deepEqual(here, { pid: 1, hurt: 7 });
		assert.deepEqual(waiting.value, here);
	});

	// A round of the playoffs is one record, whoever plays which game of it.
	test("two games of a round at once: both wins stay on the bracket", async () => {
		const bracket = (first: number, second: number) => ({
			season: 2026,
			series: [[{ home: { won: first } }, { home: { won: second } }]],
		});
		(idb as any).league = makeLeagueDb({
			playoffSeries: [bracket(1, 3)], // (with ours)
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const put = {
			store: "playoffSeries" as any,
			id: 2026,
			type: "put" as const,
		};
		const ours = {
			id: "sim",
			authorId: "me",
			action: "playMenu.simGame",
			changeset: {
				changes: [
					{
						...put,
						value: bracket(1, 3),
						patch: [[["series", 0, 1, "home", "won"], 3]] as any,
					},
				],
			},
		};
		const run = await openRun({ entries: [ours], save: async () => {} });
		await stageVersion(run, {
			...vcs(8, [{ ...put, value: bracket(2, 2) }]),
			action: "playMenu.simGame",
		});
		await commitRun(run);
		assert.deepEqual(
			(await (idb as any).league.getAll("playoffSeries"))[0].series,
			bracket(2, 3).series,
		);
		// And what goes up is the whole bracket, with both.
		assert.deepEqual(wireChange(ours.changeset.changes[0]!), {
			...put,
			value: bracket(2, 3),
		});
	});

	// Ours can leave this copy a shape their patch wasn't made from. It must
	// never stop the versions from landing: ours can't publish until they have.
	test("theirs not lining up with a record of ours lands, and ours goes whole", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, hurt: 0, stats: [] }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const { here, waiting } = await landOver(
			ourSim({ pid: 1, hurt: 0, stats: [] }, [[["stats"], []]]),
			{ patch: [[["stats", 0, "gp"], 11]] },
		);
		assert.strictEqual(await readAppliedVersion(), 8);
		assert.isUndefined(waiting.patch);
		assert.deepEqual(waiting.value, here);
	});

	test("one of ours found in the room no longer lies over what lands", async () => {
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, hurt: 0 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const saved: string[] = [];
		const run = await openRun({
			entries: [ourSim({ pid: 1, hurt: 0 }, [[["hurt"], 0]]) as any],
			save: async (entry) => {
				saved.push(entry.id);
			},
		});
		const hurt = (n: number) => [
			{
				store: "players" as any,
				id: 1,
				type: "put" as const,
				value: undefined,
				patch: [[["hurt"], n]] as any,
			},
		];
		await stageVersion(run, vcs(8, hurt(3)));
		landedInRoom(run, "sim");
		await stageVersion(run, vcs(9, hurt(5)));
		await commitRun(run);
		assert.strictEqual(
			(await (idb as any).league.getAll("players"))[0].hurt,
			5,
		);
		assert.deepEqual(saved, []);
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

	// A flush meanwhile may have put an older copy of a row it wrote down after
	// the version: that row is owed again. Only that one - all of them used to
	// be, the flush that wrote them overlapped the next versions, and a walk
	// wrote everything twice from there on.
	test("a flush during the apply leaves the rows it wrote owed, and no others", async () => {
		(idb as any).league = makeLeagueDb({
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		const db = (idb as any).league;
		const transaction = db.transaction;
		db.transaction = (stores?: string | string[]) => {
			const tx = transaction(stores);
			if (stores !== undefined) {
				for (const watch of (idb.cache as any)._flushWatches) {
					watch.set("players", new Set([2]));
				}
			}
			return tx;
		};
		await applyVersionedChangeset(vcs(8, [tradePut(1, 3), tradePut(2, 4)]));
		const owed = (idb.cache as any)._dirtyRecords.players as Set<number>;
		assert.isFalse(owed.has(1));
		assert.isTrue(owed.has(2));
		assert.strictEqual((idb.cache as any)._flushWatches.size, 0);
	});
});

// A version lands while something of this device's own is going on. What lands
// is the room's already: it is never this device's change. What this device
// changed itself and hasn't sent yet stays, laid over it.
describe("a version landing while a change is being made here", () => {
	let restoreCache: () => void;

	const player1 = () => ({
		pid: 1,
		tid: 5,
		injury: { type: "Healthy", gamesRemaining: 0 },
		stats: [{ gp: 10, pts: 100 }],
	});

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
		changeTracker.disable();
		changeTracker.reset();
		(idb as any).league = makeLeagueDb({
			players: [player1()],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 7 }],
		});
		await idb.cache.players.put(player1() as any);
		(idb.cache as any)._dirtyRecords.players.clear();
		changeTracker.enable();
	});

	afterEach(() => {
		restoreCache();
		setApplyGuard(undefined);
		changeTracker.disable();
		changeTracker.reset();
		changeTracker.clearBases();
	});

	const theirs = (value: object, extra: object = {}) => ({
		store: "players" as any,
		id: 1,
		type: "put" as const,
		value,
		...extra,
	});
	const here = async () => (await idb.cache.players.get(1)) as any;

	// What a move is made from (moves.ts): every record it wrote as it was.
	test("a move keeps what it was made from, as the room has it by then", async () => {
		await changeTracker.runCaptured(async () => {
			const p = (await idb.cache.players.get(1)) as any;
			p.tid = 2;
			await idb.cache.players.put(p);
			await idb.cache.events.put({ eid: 50, type: "trade" } as any);
			await applyVersionedChangeset(
				vcs(8, [theirs({ ...player1(), hof: true }, { paths: [["hof"]] })]),
			);
		});
		const { before, lost } = await captureChangeset();
		assert.deepEqual(before, {
			"players:1": { ...player1(), hof: true },
			"events:50": null,
		});
		assert.isUndefined(lost);

		// Nothing that moves nobody.
		await changeTracker.runCaptured(async () => {
			const p = (await idb.cache.players.get(1)) as any;
			p.rosterOrder = 3;
			await idb.cache.players.put(p);
		});
		assert.isUndefined((await captureChangeset()).before);
	});

	test("one whose player went elsewhere before it was done is lost, written before or after", async () => {
		for (const writes of ["before", "after"]) {
			let version = (await readAppliedVersion()) + 1;
			await applyVersionedChangeset(vcs(version, [theirs(player1())]));
			await changeTracker.runCaptured(async () => {
				const p = structuredClone(await idb.cache.players.get(1)) as any;
				p.tid = 2;
				if (writes === "before") {
					await idb.cache.players.put(p);
				}
				version += 1;
				await applyVersionedChangeset(
					vcs(version, [theirs({ ...player1(), tid: 9 })]),
				);
				if (writes === "after") {
					await idb.cache.players.put(p);
				}
			});
			const { before, lost } = await captureChangeset();
			assert.strictEqual(lost, "players:1", writes);
			assert.deepEqual(before, { "players:1": { ...player1(), tid: 9 } });
		}
	});

	// (The dashboard's headlines loading is such a call. The whole version went
	// back to the room as this device's own.)
	test("nothing of it is sent back, whatever call is under way", async () => {
		await changeTracker.runCaptured(async () => {
			await idb.cache.players.getAll();
			await applyVersionedChangeset(
				vcs(8, [
					tradePut(1, 3),
					tradePut(2, 4),
					{ store: "schedule" as any, id: 9, type: "delete" as const },
				]),
			);
		});
		changeTracker.beginSim("playMenu.simGame");
		await applyVersionedChangeset(vcs(9, [tradePut(1, 6)]));
		changeTracker.endSim("playMenu.simGame");
		assert.deepEqual((await captureChangeset()).changes, []);
		assert.strictEqual((await here()).tid, 6);
	});

	test("an edit not sent yet stays over it, and sends its own fields", async () => {
		await changeTracker.runCaptured(async () => {
			const p = await here();
			p.tid = 2;
			await idb.cache.players.put(p);
			const after = player1();
			after.stats[0]!.gp = 11;
			after.injury = { type: "Sprained Ankle", gamesRemaining: 4 };
			await applyVersionedChangeset(vcs(8, [theirs(after)]));
		});
		assert.strictEqual((await here()).tid, 2);
		assert.strictEqual((await here()).stats[0].gp, 11);
		assert.strictEqual((await here()).injury.gamesRemaining, 4);
		// (The database has it without ours.)
		assert.isTrue((idb.cache as any)._dirtyRecords.players.has(1));
		const [change] = (await captureChangeset()).changes as any[];
		assert.deepEqual(change.paths, [["tid"]]);
		assert.strictEqual(change.value.stats[0].gp, 11);
	});

	test("a game not sent yet stays over another device's, and sends what it changed", async () => {
		changeTracker.beginSim("playMenu.simGame");
		const p = await here();
		p.stats[0].gp = 11;
		p.stats[0].pts = 120;
		await idb.cache.players.put(p);
		await applyVersionedChangeset(
			vcs(8, [
				theirs(undefined as any, {
					patch: [[["injury"], { type: "Bruised Knee", gamesRemaining: 2 }]],
				}),
			]),
		);
		const [change] = (await captureChangeset()).changes as any[];
		changeTracker.endSim("playMenu.simGame");
		assert.deepEqual((await here()).stats[0], { gp: 11, pts: 120 });
		assert.strictEqual((await here()).injury.gamesRemaining, 2);
		assert.sameDeepMembers(change.patch, [
			[["stats", 0, "gp"], 11],
			[["stats", 0, "pts"], 120],
		]);
	});

	// (No base: a second write after the first went up, or a store a sim's
	// changes go up whole for.)
	test("a change that goes whole keeps its fields, and takes theirs", async () => {
		await changeTracker.runCaptured(async () => {
			await idb.cache.schedule.put({ gid: 1, awayTid: 0, day: 3 } as any);
		});
		await applyVersionedChangeset(
			vcs(8, [
				{
					store: "schedule" as any,
					id: 1,
					type: "put" as const,
					value: { gid: 1, awayTid: 0, day: 2 },
				},
			]),
		);
		assert.strictEqual(((await idb.cache.schedule.get(1)) as any).day, 3);
		await applyVersionedChangeset({
			...vcs(9, [
				{
					store: "schedule" as any,
					id: 1,
					type: "put" as const,
					value: { gid: 1, awayTid: 5, day: 2 },
					paths: [["awayTid"]],
				},
			]),
			action: "main.edit",
		});
		const [change] = (await captureChangeset()).changes as any[];
		assert.deepEqual(change, {
			store: "schedule",
			id: 1,
			type: "put",
			value: { gid: 1, awayTid: 5, day: 3 },
		});
	});

	test("a delete not sent yet stands", async () => {
		await changeTracker.runCaptured(async () => {
			await idb.cache.players.delete(1);
			await applyVersionedChangeset(vcs(8, [theirs(player1())]));
		});
		assert.isUndefined(await here());
		assert.isTrue((idb.cache as any)._deletes.players.has(1));
		assert.deepEqual((await captureChangeset()).changes, [
			{ store: "players" as any, id: 1, type: "delete" },
		]);
	});

	test("a sim's later write goes up against what landed", async () => {
		changeTracker.beginSim("playMenu.day");
		await here();
		await applyVersionedChangeset(
			vcs(8, [theirs({ ...player1(), tid: 3, stats: [{ gp: 11, pts: 104 }] })]),
		);
		const p = await here();
		p.stats[0].gp = 12;
		await idb.cache.players.put(p);
		const [change] = (await captureChangeset()).changes as any[];
		changeTracker.endSim("playMenu.day");
		assert.deepEqual(change.patch, [[["stats", 0, "gp"], 12]]);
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
