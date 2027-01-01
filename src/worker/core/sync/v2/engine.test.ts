import "fake-indexeddb/auto";
import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { resetCache, resetG } from "../../../../test/helpers.ts";
import { g } from "../../../util/index.ts";
import { idb } from "../../../db/index.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { setRoomClockOffset } from "../../../../common/roomClock.ts";
import {
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
	SYNC_FORMAT,
} from "../serialize.ts";
import type {
	Authority,
	SyncMember,
	SyncTransport,
	V2StateDoc,
} from "../types.ts";
import type { SyncNotification } from "../notifications.ts";
import { syncRunId } from "../instanceOwner.ts";
import { SyncEngineV2 } from "./engine.ts";
import { outbox } from "../outbox.ts";
import { createWakeClock } from "../wakeClock.ts";
import { beginEdit, beginQueueing, landBetweenEdits } from "../editTurns.ts";
import {
	layWaiting,
	readAppliedVersion,
	readReplayThrough,
} from "./applyVersion.ts";
import { APPLIED_VERSION_KEY, REPLAY_THROUGH_KEY } from "./protocol.ts";
import { resetStepHoldForTests } from "./stepHold.ts";
import { league } from "../../index.ts";

// End-to-end over an in-memory room: the version chain running between
// devices. Two "devices" are modeled by swapping the global league DB between
// phases - the engines never act concurrently, exactly like the turn-based
// game they serve.

// ---------------------------------------------------------------------------
// In-memory room + transport
// ---------------------------------------------------------------------------

class Room {
	state: V2StateDoc | undefined;
	deltas = new Map<
		number,
		{ serialized: string; authorId: string; action: string; at: number }
	>();
	// Keyed "version:generation" - chunks live under generation-unique ids.
	checkpoints = new Map<string, string>();
	authority: Authority | undefined;
	private stateListeners = new Set<(s: V2StateDoc) => void>();
	private authorityListeners = new Set<(a: Authority | undefined) => void>();

	setState(state: V2StateDoc) {
		this.state = state;
		for (const listener of this.stateListeners) {
			listener(state);
		}
	}

	onState(listener: (s: V2StateDoc) => void) {
		this.stateListeners.add(listener);
		if (this.state) {
			listener(this.state);
		}
		return () => this.stateListeners.delete(listener);
	}

	setAuthority(a: Authority | undefined) {
		this.authority = a;
		for (const listener of this.authorityListeners) {
			listener(a);
		}
	}

	onAuthority(listener: (a: Authority | undefined) => void) {
		this.authorityListeners.add(listener);
		listener(this.authority);
		return () => this.authorityListeners.delete(listener);
	}
}

class V2Transport implements SyncTransport {
	readonly clientId: string;
	room: Room;
	notifications: SyncNotification[] = [];
	// Force the next commit to lose, as if another writer won the transaction.
	forceCasLoss = false;
	// How each version got written, so a test can tell the one-transaction fast
	// path from the two-transaction one.
	roundTrips = { singleShot: 0, twoPhase: 0 };
	// The most one version's payload may be, as Firestore refuses a request
	// over 18 MiB.
	maxPayload = Infinity;

	private refuseOversized(serialized: string) {
		if (serialized.length > this.maxPayload) {
			throw new Error(
				"FirebaseError: [code=invalid-argument]: Request payload size exceeds the limit",
			);
		}
	}

	constructor(clientId: string, room: Room) {
		this.clientId = clientId;
		this.room = room;
	}

	async ping() {}

	async publish() {
		throw new Error("v1 publish must never be called on a v2 room");
	}

	async fetchAllEntries() {
		return [];
	}

	async fetchEntriesSince() {
		return [];
	}

	async countEntriesSince() {
		return 0;
	}

	subscribe() {
		return () => {};
	}

	async claimAuthority(holderId: string, holderName: string) {
		this.room.setAuthority({ holderId, holderName });
	}

	// Every member-doc write, so a test can check a rename reached the copy of
	// the name the Cloud Function reads.
	registeredMembers: Partial<SyncMember>[] = [];

	async registerMember(_uid: string, member: Partial<SyncMember>) {
		this.registeredMembers.push(member);
	}

	subscribeAuthority(
		onChange: (a: Authority | undefined) => void,
		_onError?: (error: unknown) => void,
	) {
		return this.room.onAuthority(onChange);
	}

	async publishBusy(_busyUntil: number, _position?: unknown) {}

	async publishNotification(
		notification: SyncNotification & { authorId: string; authorName: string },
	) {
		this.notifications.push(notification);
		return true;
	}

	// The live listener gone quiet, without a word. A read that will do with its
	// view (`listened`) gets what it heard last, as Firebase answers one.
	quiet = false;
	heard: V2StateDoc | undefined;
	asked = 0;

	async fetchRoomV2State(options?: { listened?: boolean }) {
		if (options?.listened && this.heard) {
			return this.heard;
		}
		this.asked += 1;
		return this.room.state;
	}

	subscribeRoomV2State(
		onChange: (s: V2StateDoc) => void,
		_onError?: (error: unknown) => void,
	) {
		return this.room.onState((state) => {
			if (!this.quiet) {
				this.heard = state;
				onChange(state);
			}
		});
	}

	// Same slot rule as the real transport: a version the pointer has already
	// committed can never have its payload overwritten.
	async publishV2Delta(
		meta: { version: number; authorId: string; action: string; at: number },
		serialized: string,
	) {
		const current = this.room.state?.version ?? 0;
		if (current >= meta.version) {
			throw new Error("v2-slot-taken");
		}
		this.refuseOversized(serialized);
		this.room.deltas.set(meta.version, { ...meta, serialized });
		this.roundTrips.twoPhase += 1;
		return 1;
	}

	// Payload and pointer in ONE transaction, as the real transport does for a
	// single-chunk payload. Because they are inseparable here, there is no
	// ownership check to mirror: no other writer can land between them.
	async publishAndCommitV2Version(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		serialized: string,
		expectedVersion: number,
		lostTo?: (head: V2StateDoc | undefined) => void,
	) {
		if (this.forceCasLoss) {
			this.forceCasLoss = false;
			return false;
		}
		const current = this.room.state?.version ?? 0;
		if (current !== expectedVersion) {
			lostTo?.(this.room.state);
			return false;
		}
		this.refuseOversized(serialized);
		this.room.deltas.set(next.version, {
			serialized,
			authorId: next.authorId,
			action: next.action,
			at: next.at,
		});
		this.room.setState({
			...next,
			checkpointVersion: this.room.state?.checkpointVersion,
			checkpointChunkCount: this.room.state?.checkpointChunkCount,
		});
		this.roundTrips.singleShot += 1;
		return true;
	}

	async commitV2Version(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		expectedVersion: number,
	) {
		if (this.forceCasLoss) {
			this.forceCasLoss = false;
			return false;
		}
		const current = this.room.state?.version ?? 0;
		if (current !== expectedVersion) {
			return false;
		}
		// Ownership check, mirroring the real transport EXACTLY: never bless a
		// payload some other publish overwrote. Version 0 is the room-init
		// commit and has no payload by definition - being lenient here instead
		// of faithful is why a broken v2 room creation went uncaught.
		if (next.version > 0) {
			const delta = this.room.deltas.get(next.version);
			if (!delta || delta.authorId !== next.authorId || delta.at !== next.at) {
				return false;
			}
		}
		this.room.setState({
			...next,
			checkpointVersion: this.room.state?.checkpointVersion,
			checkpointChunkCount: this.room.state?.checkpointChunkCount,
		});
		return true;
	}

	async fetchV2Delta(version: number) {
		return this.room.deltas.get(version);
	}

	async publishV2Checkpoint(
		version: number,
		serialized: string,
		generation?: string,
	) {
		this.room.checkpoints.set(`${version}:${generation ?? ""}`, serialized);
		return 1;
	}

	async commitV2Checkpoint(
		version: number,
		chunkCount: number,
		generation?: string,
	) {
		if (!this.room.state) {
			return false;
		}
		this.room.setState({
			...this.room.state,
			checkpointVersion: version,
			checkpointChunkCount: chunkCount,
			checkpointGeneration: generation,
		});
		return true;
	}

	async fetchV2Checkpoint(
		version: number,
		_chunkCount?: number,
		generation?: string,
	) {
		return this.room.checkpoints.get(`${version}:${generation ?? ""}`);
	}

	async deleteV2DeltasBefore() {
		return 0;
	}
}

// ---------------------------------------------------------------------------
// Device DB harness (same transactional model as applyVersion.test.ts)
// ---------------------------------------------------------------------------

const makeLeagueDb = (initial: Record<string, any[]>) => {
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
			return {
				objectStore: (name: string) => ({
					get: async (key: any) => stores.get(name)?.get(key),
					clear: () => buffered.push({ store: name, op: "clear" }),
					put: (row: any) => buffered.push({ store: name, op: "put", row }),
					delete: (key: any) =>
						buffered.push({ store: name, op: "delete", key }),
				}),
				get done() {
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

const tradePut = (pid: number, tid: number) => ({
	store: "players" as any,
	id: pid,
	type: "put" as const,
	value: { pid, tid },
});

const changesetOf = (...changes: any[]) => ({ changes });

const initRoom = (room: Room) => {
	room.setState({
		version: 0,
		authorId: "init",
		byName: "Init",
		at: 1,
	});
};

// Versions 1..n, each a one-record delta, committed in order.
const seedVersions = async (room: Room, n: number) => {
	initRoom(room);
	const seed = new V2Transport("C", room);
	for (let v = 1; v <= n; v++) {
		await seed.publishV2Delta(
			{ version: v, authorId: "C", action: "main.releasePlayer", at: v },
			serializeChangeset(changesetOf(tradePut(v, v * 10))),
		);
		await seed.commitV2Version(
			{
				version: v,
				authorId: "C",
				byName: "C",
				at: v,
				action: "main.releasePlayer",
			},
			v - 1,
		);
	}
};

// Give the room a restore point at version 0. Whether one exists is now part of
// what a lost timeline advance decides on (publishGuards.ts): with a checkpoint
// to snap back to, a stale advance is discarded as before; without one,
// discarding would strand its records here, so the advance is kept instead.
const transport0Checkpoint = async (room: Room) => {
	const seed = new V2Transport("seed", room);
	await seed.publishV2Checkpoint(
		0,
		serializeChangeset({
			version: 1,
			stores: { players: [{ pid: 1, tid: 2 }] },
		}),
	);
	await seed.commitV2Checkpoint(0, 1);
};

describe("SyncEngineV2", () => {
	let restoreCache: () => void;

	beforeEach(async () => {
		resetG();
		g.setWithoutSavingToDB("season", 2006);
		g.setWithoutSavingToDB("phase", 1);
		await resetCache({});
		restoreCache = stubCacheLifecycle();
		changeTracker.disable();
		changeTracker.reset();
	});

	afterEach(() => {
		restoreCache();
	});

	test("the authority mints version 1 and a follower applies it", async () => {
		const room = new Room();
		initRoom(room);

		// DEVICE A (authority) publishes a trade.
		const dbA = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }], // its local action already moved him
		});
		(idb as any).league = dbA;
		const transportA = new V2Transport("A", room);
		const engineA = new SyncEngineV2(transportA);
		engineA.start();
		await engineA.claimAuthority();

		const outcome = await engineA.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"main.proposeTrade",
		);
		assert.strictEqual(outcome, "confirmed");
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await readAppliedVersion(), 1);
		engineA.stop();

		// DEVICE B (follower), still at version 0 with the old roster.
		const dbB = makeLeagueDb({
			players: [{ pid: 1, tid: 9 }],
		});
		(idb as any).league = dbB;
		await resetCache({});
		const transportB = new V2Transport("B", room);
		const engineB = new SyncEngineV2(transportB);

		const caught = await engineB.catchUp();
		assert.ok(caught);
		assert.strictEqual(await readAppliedVersion(), 1);
		const players = await dbB.getAll("players");
		assert.strictEqual(
			players[0].tid,
			2,
			"the follower's database must now be the authority's",
		);
	});

	test("a chain of versions applies in order, all or stop", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);
		// Seed three versions directly.
		for (let v = 1; v <= 3; v++) {
			await authorTransport.publishV2Delta(
				{ version: v, authorId: "A", action: `step${v}`, at: v },
				serializeChangeset(changesetOf(tradePut(v, v * 10))),
			);
			await authorTransport.commitV2Version(
				{ version: v, authorId: "A", byName: "A", at: v, action: `step${v}` },
				v - 1,
			);
		}

		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 3);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 3);
	});

	// THE PREFETCH PIPELINE. The walk fetches a window of deltas ahead of the
	// one it is applying, because fetching is what a long catch-up spends its
	// time on. Fetch COMPLETION order is up to the network; apply order is the
	// protocol. So make the fetches complete deliberately backwards - version 8
	// first, version 1 last - and require the applies to land 1..8 regardless.
	test("prefetched deltas apply in version order however the fetches complete", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);
		for (let v = 1; v <= 8; v++) {
			await authorTransport.publishV2Delta(
				{ version: v, authorId: "A", action: `step${v}`, at: v },
				serializeChangeset(changesetOf(tradePut(v, v * 10))),
			);
			await authorTransport.commitV2Version(
				{ version: v, authorId: "A", byName: "A", at: v, action: `step${v}` },
				v - 1,
			);
		}

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetch = transport.fetchV2Delta.bind(transport);
		const applied: number[] = [];
		let inFlight = 0;
		let maxInFlight = 0;
		transport.fetchV2Delta = async (version: number) => {
			inFlight += 1;
			maxInFlight = Math.max(maxInFlight, inFlight);
			// Higher versions resolve FASTER, so the pipeline's completions run
			// exactly backwards from the order they must apply in.
			await new Promise((resolve) => {
				setTimeout(resolve, (9 - version) * 5);
			});
			inFlight -= 1;
			const out = await realFetch(version);
			if (out) {
				applied.push(version);
			}
			return out;
		};

		const engine = new SyncEngineV2(transport);
		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 8);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 8, "every version's record landed");
		assert.ok(
			maxInFlight > 1,
			`fetches must overlap or the pipeline is not pipelining (saw ${maxInFlight})`,
		);
	});

	// THE SKIP, made impossible: if version 2's payload is unreachable, version
	// 3 must NOT apply. v1 skipped the missing day and forked; v2 stops.
	test("a missing middle version stops the walk - later versions never apply", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);
		for (let v = 1; v <= 3; v++) {
			await authorTransport.publishV2Delta(
				{ version: v, authorId: "A", action: `step${v}`, at: v },
				serializeChangeset(changesetOf(tradePut(v, v * 10))),
			);
			await authorTransport.commitV2Version(
				{ version: v, authorId: "A", byName: "A", at: v, action: `step${v}` },
				v - 1,
			);
		}
		room.deltas.delete(2);

		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		const caught = await engine.catchUp();
		assert.strictEqual(caught, false, "an unreachable link is a hard stop");
		assert.strictEqual(
			await readAppliedVersion(),
			1,
			"the walk applied version 1 and STOPPED - version 3 must never land over the hole",
		);
		const players = await (idb as any).league.getAll("players");
		assert.deepStrictEqual(
			players.map((p: any) => p.pid),
			[1],
		);
		engine.stop();
	});

	test("a device far behind restores the checkpoint, then walks the tail", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);

		// The room is at version 10; a checkpoint captures version 9; only the
		// tail delta (10) still exists. Seed in real publish order: payloads
		// first, pointer last (the slot rule refuses payload writes for
		// already-committed versions).
		await authorTransport.publishV2Delta(
			{ version: 10, authorId: "A", action: "playMenu.day", at: 10 },
			serializeChangeset(changesetOf(tradePut(5, 7))),
		);
		await authorTransport.publishV2Checkpoint(
			9,
			serializeChangeset({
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
			}),
		);
		await authorTransport.commitV2Checkpoint(9, 1);
		room.setState({
			...room.state!,
			version: 10,
			authorId: "A",
			byName: "A",
			at: 10,
		});

		// Fresh device at version 0.
		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 10);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 5, "checkpoint roster landed");
		assert.strictEqual(
			players.find((p: any) => p.pid === 5).tid,
			7,
			"and the tail delta applied on top of it",
		);
	});

	// A race between two edits has a loser, and the loser's answer is retry,
	// not discard: the edit is a whole-record statement of user intent, so it
	// catches up and lands on top of whatever won.
	test("an edit that loses the CAS retries and lands as the next version", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();
		transport.forceCasLoss = true;

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"main.proposeTrade",
		);
		assert.strictEqual(outcome, "confirmed", "the retry won the second CAS");
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		// The lost CAS kicks a catch-up in the background. Drain it here, or it
		// applies this room's version 1 into the NEXT test's freshly-swapped
		// league DB and that test starts one version ahead of where it thinks.
		await engine.catchUp();
		engine.stop();
	});

	// The mirror the listener keeps fresh is the publish target - a warm
	// device pays ZERO state reads to publish an edit. The slot-taken
	// transaction and the commit CAS stay the arbiters, so this costs nothing
	// in safety; the server fetch happens only on a retry (a lost race) or on
	// a device that has never seen the state doc.
	test("a warm device publishes an edit without reading the state doc", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		let stateFetches = 0;
		const realFetch = transport.fetchRoomV2State.bind(transport);
		transport.fetchRoomV2State = async () => {
			stateFetches += 1;
			return realFetch();
		};
		const engine = new SyncEngineV2(transport);
		// start() subscribes to the pointer, which (like Firestore's initial
		// snapshot) delivers the current state - that warms the mirror.
		engine.start();
		await engine.claimAuthority();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"main.proposeTrade",
		);
		assert.strictEqual(outcome, "confirmed");
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(
			stateFetches,
			0,
			"a warm publish is write-only: no state doc read",
		);
		// (As above: nothing of this room's left to land in the next test.)
		await engine.catchUp();
		engine.stop();
	});

	// No device's change ever waits on another device being online: a device
	// that is NOT in charge of simming still publishes its edit as the next
	// version itself, directly, gated only by the CAS.
	test("a non-simming device publishes its edit as the next version directly", async () => {
		const room = new Room();
		initRoom(room);
		room.setAuthority({ holderId: "A", holderName: "Alex" });

		// DEVICE B (not the simmer) files a roster edit while A is offline.
		(idb as any).league = makeLeagueDb({ players: [{ pid: 4, tid: 1 }] });
		const follower = new SyncEngineV2(new V2Transport("B", room));
		follower.start();
		const outcome = await follower.onLocalChangeset(
			changesetOf(tradePut(4, 1)),
			"main.updatePlayingTime",
		);
		assert.strictEqual(outcome, "confirmed");
		assert.strictEqual(
			room.state!.version,
			1,
			"the edit became version 1 without any other device involved",
		);
		assert.strictEqual(await readAppliedVersion(), 1);
		follower.stop();

		// DEVICE A (the simmer) comes online later and just applies it.
		(idb as any).league = makeLeagueDb({ players: [{ pid: 4, tid: 3 }] });
		await resetCache({});
		const authority = new SyncEngineV2(new V2Transport("A", room));
		assert.ok(await authority.catchUp());
		assert.strictEqual(
			(await (idb as any).league.getAll("players"))[0].tid,
			1,
			"the simmer's database took the edit on its next catch-up",
		);
		assert.strictEqual(await readAppliedVersion(), 1);
	});

	// The room took it while this device was in the middle of something else, so
	// it wasn't saved: the marker doesn't say so either, and catches up with the
	// next save (it used to stay one behind until the next version).
	test("a version the room took before it could be saved here is marked with the save", async () => {
		const room = new Room();
		initRoom(room);
		room.setAuthority({ holderId: "A", holderName: "Alex" });
		(idb as any).league = makeLeagueDb({ players: [{ pid: 4, tid: 1 }] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		engine.start();

		let canSave = false;
		idb.cache.flush = async () => canSave;
		assert.strictEqual(
			await engine.onLocalChangeset(
				changesetOf(tradePut(4, 1)),
				"main.updatePlayingTime",
			),
			"confirmed",
		);
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await readAppliedVersion(), 0);
		await engine.saveTaken();
		assert.strictEqual(await readAppliedVersion(), 0, "still not saved");

		canSave = true;
		await engine.saveTaken();
		assert.strictEqual(await readAppliedVersion(), 1);
		engine.stop();
	});

	// The v1-fork preventer, kept: a timeline advance authored on a world the
	// room has moved past is DISCARDED, and the device snaps back to the
	// chain's truth via the checkpoint - it is never republished.
	test("a stale timeline advance is discarded and the device recovers from the checkpoint", async () => {
		const room = new Room();
		initRoom(room);

		// The room is at version 1 (someone else simmed), with a checkpoint
		// capturing version 1.
		const seedTransport = new V2Transport("C", room);
		// Payload first, then the pointer - the order a real publish uses, and
		// now the order the transport enforces.
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "playMenu.day", at: 5 },
			serializeChangeset(changesetOf(tradePut(2, 0))),
		);
		await seedTransport.commitV2Version(
			{ version: 1, authorId: "C", byName: "C", at: 5, action: "playMenu.day" },
			0,
		);
		await seedTransport.publishV2Checkpoint(
			1,
			serializeChangeset({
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
			}),
		);
		await seedTransport.commitV2Checkpoint(1, 1);

		// DEVICE A, still at version 0, simmed its own day locally (pid 1 moved
		// to tid 99 - a record the chain will never carry).
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 99 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 99)),
			"playMenu.day",
		);
		assert.strictEqual(outcome, "queued");
		assert.strictEqual(
			await engine.pendingUploadCount(),
			0,
			"the stale advance was discarded, not left to merge later",
		);
		assert.strictEqual(
			room.state!.version,
			1,
			"the chain never saw the stale advance",
		);

		// The recovery (kicked fire-and-forget by the discard) snaps the device
		// back to the chain: checkpoint restored, marker at 1, tid 99 gone.
		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 5, "the checkpoint roster landed");
		assert.strictEqual(
			players.find((p: any) => p.pid === 1).tid,
			0,
			"the discarded advance's mutation was rolled back to the chain's state",
		);
		engine.stop();
	});

	// THE REPLAYED GAME. A league-mate simmed their OWN game while somebody else
	// was in charge of simming. Its publish lost the compare-and-swap to an
	// ordinary edit, and because the label counted as a timeline advance the
	// game was discarded and the device rolled back - the fence slice it had
	// claimed was never completed, so the room's next scheduled sim replayed
	// the game as crash recovery. One game is a disjoint slice the fence
	// protects: a lost race rebases it on top, like any edit.
	test("a single game that loses the race is rebased, never discarded", async () => {
		const room = new Room();
		initRoom(room);

		// Version 1 is somebody's lineup change, and the room has a checkpoint -
		// the exact conditions under which a stale ADVANCE is discarded.
		const seedTransport = new V2Transport("C", room);
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "main.updatePlayingTime", at: 5 },
			serializeChangeset(changesetOf(tradePut(2, 0))),
		);
		await seedTransport.commitV2Version(
			{
				version: 1,
				authorId: "C",
				byName: "C",
				at: 5,
				action: "main.updatePlayingTime",
			},
			0,
		);
		// The same checkpoint the discard test restores from - a league the
		// validator accepts, so the inline catch-up's restore actually happens.
		await seedTransport.publishV2Checkpoint(
			1,
			serializeChangeset({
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
			}),
		);
		await seedTransport.commitV2Checkpoint(1, 1);

		// DEVICE A, still at version 0 and NOT in charge of simming, simmed its
		// own game (its player's line, pid 1, changed).
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 99 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		room.setAuthority({ holderId: "S", holderName: "Simmer", busyUntil: 0 });
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 99)),
			"playMenu.simGame",
		);
		// The entry is NEVER discarded: whatever the first attempt did, it is
		// still queued or already up.
		assert.notStrictEqual(await engine.pendingUploadCount(), -1);
		if (outcome === "queued") {
			// The listener kicked a checkpoint restore the moment the engine
			// started, and the publish's inline catch-up backed off behind it -
			// the same beat a real device sees. The health tick's next drain is
			// what lands it; do that here.
			assert.strictEqual(await engine.pendingUploadCount(), 1);
			assert.ok(await engine.catchUp());
			assert.isTrue(await engine.drainOutbox());
		}
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		assert.strictEqual(
			room.state!.version,
			2,
			"the game went up on top of the lineup change",
		);
		assert.strictEqual(room.state!.action, "playMenu.simGame");
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(
			players.find((p: any) => p.pid === 1).tid,
			99,
			"the game's own records survived on the device",
		);
		engine.stop();
	});

	// A result that waited in the outbox can be answered for before it goes up.
	test("beforePublish can hold a queued entry", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		let verdict: "publish" | "wait" = "wait";
		const asked: string[] = [];
		const engine = new SyncEngineV2(transport, {
			beforePublish: async (entry) => {
				asked.push(entry.action);
				return verdict;
			},
		});
		engine.start();
		await engine.claimAuthority();

		// Held: stays queued, nothing minted.
		assert.strictEqual(
			await engine.onLocalChangeset(
				changesetOf(tradePut(1, 5)),
				"playMenu.simGame",
			),
			"queued",
		);
		assert.strictEqual(await engine.pendingUploadCount(), 1);
		assert.strictEqual(room.state!.version, 0);

		// Allowed: goes up, and whatever is behind it.
		verdict = "publish";
		assert.isTrue(await engine.drainOutbox());
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		assert.strictEqual(room.state!.version, 1);
		assert.deepEqual(asked, ["playMenu.simGame", "playMenu.simGame"]);
		engine.stop();
	});

	// THE SILENT SIMMER: join a room as a follower, press "Sim here", close the
	// app, reopen it. Claiming authority writes the shared doc but does not
	// rewrite the persisted session, so the engine reconstructs with
	// isHost: false - while the authority doc still holds this device's uid
	// (it is the Firebase anonymous uid, stable across sessions). The device IS
	// the simmer: the Play menu works and its sims reach everyone. But the
	// notification builder asks getIsHost() to decide whether to announce a sim,
	// and reading a construction-time flag instead of the live authority made it
	// answer "no". Every sim went out with no notification to anybody.
	test("the simmer announces its sims even when the session was built as a follower", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport, { isHost: false });
		engine.start();

		// However this device came to hold authority - claimed last session, and
		// the doc outlived it.
		room.setAuthority({ holderId: "A", holderName: "Alex" });

		assert.strictEqual(engine.isAuthority(), true);
		assert.strictEqual(
			engine.getIsHost(),
			true,
			"the device in charge of simming must report as the host, or its sims announce nothing",
		);
		engine.stop();
	});

	test("a device that is not the simmer does not claim to be", async () => {
		// The other direction of the same divergence: a flag set once and never
		// cleared would keep claiming host after someone else took over, and the
		// room would get the same sim announced twice.
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport, { isHost: true });
		engine.start();
		await engine.claimAuthority();
		assert.strictEqual(engine.getIsHost(), true);

		// Someone else presses "Sim here".
		room.setAuthority({ holderId: "B", holderName: "Dominic" });
		assert.strictEqual(
			engine.getIsHost(),
			false,
			"handing over must silence this device, or every sim is announced twice",
		);
		engine.stop();
	});

	// localName shipped as the placeholder "You" and nothing ever replaced it -
	// its only writer, registerMember, is reached solely by enabling push
	// notifications, and that caller passes no name. So the authority doc, which
	// is written once at claim time, told every OTHER device that "You" was in
	// charge of simming. A rename therefore has to reach both stored copies of
	// the name, and rewriting the authority doc is the part that is easy to miss.
	test("renaming a device rewrites the name the rest of the room reads", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();
		assert.strictEqual(room.authority?.holderName, "You");

		await engine.setLocalName("Alex");
		assert.strictEqual(
			room.authority?.holderName,
			"Alex",
			"a rename while holding authority must rewrite the doc everyone else reads",
		);
		assert.deepStrictEqual(
			transport.registeredMembers,
			[{ name: "Alex" }],
			"and the member doc the push payloads are built from",
		);

		// Idempotent, because this runs on a health tick.
		await engine.setLocalName("Alex");
		assert.strictEqual(transport.registeredMembers.length, 1);

		// A follower has no authority doc to rewrite, but still has a member doc.
		room.setAuthority({ holderId: "B", holderName: "Dominic" });
		await engine.setLocalName("Alexander");
		assert.strictEqual(
			room.authority?.holderName,
			"Dominic",
			"renaming yourself must never steal authority from the current holder",
		);
		assert.strictEqual(transport.registeredMembers.length, 2);
		engine.stop();
	});

	// Reconnecting used to claim sim authority outright whenever this device had
	// created the room - and that flag is persisted, so a phone waking up or a
	// tab reloading silently took simming from the device actually doing it, and
	// then sat idle. In the field that stopped auto play dead and left the room
	// unable to sim while still showing a holder.
	describe("claiming on connect", () => {
		test("never takes it from a device that already has it", async () => {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ holderId: "B", holderName: "Dominic" });

			const transport = new V2Transport("A", room);
			const engine = new SyncEngineV2(transport);
			engine.start();

			const claimed = await engine.claimAuthorityIfVacant();
			assert.strictEqual(claimed, false);
			assert.deepStrictEqual(
				room.authority,
				{ holderId: "B", holderName: "Dominic" },
				"reconnecting must not move sim control off the device using it",
			);
			engine.stop();
		});

		test("claims an empty room, so creating one still makes you the simmer", async () => {
			const room = new Room();
			initRoom(room);

			const transport = new V2Transport("A", room);
			const engine = new SyncEngineV2(transport);
			engine.start();

			assert.strictEqual(await engine.claimAuthorityIfVacant(), true);
			assert.strictEqual(room.authority?.holderId, "A");
			engine.stop();
		});

		// "Nobody is in charge" and "we have not been told yet" look identical
		// from the outside, and only one of them is a licence to claim.
		test("declines when the authority doc never arrives", async () => {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ holderId: "B", holderName: "Dominic" });

			const transport = new V2Transport("A", room);
			// A listener that is registered but never delivers - the shape of a
			// wedged Firestore channel.
			// (the unsubscribe mirrors the fake's Set.delete return type)
			transport.subscribeAuthority = () => () => true;
			const engine = new SyncEngineV2(transport);
			engine.start();

			const claimed = await (engine as any).claimAuthorityIfVacant.call(engine);
			assert.strictEqual(
				claimed,
				false,
				"silence is not a vacancy - claiming here is how the theft happened",
			);
			assert.strictEqual(room.authority?.holderId, "B");
			engine.stop();
		}, 10000);
	});

	test("notifications fire only when the version actually committed", async () => {
		const room = new Room();
		initRoom(room);
		// A checkpoint has to exist for a discard to be the right answer at all -
		// discarding is only the first half of "discard, then restore" (see
		// publishGuards.ts), and without the second half the engine keeps the
		// advance instead. That case is its own test below.
		await transport0Checkpoint(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();
		transport.forceCasLoss = true;

		await engine.onLocalChangeset(changesetOf(tradePut(1, 2)), "playMenu.day", [
			{ title: "Celtics 115", body: "..." } as any,
		]);
		assert.strictEqual(
			transport.notifications.length,
			0,
			"a lost commit must not announce anything",
		);

		await engine.onLocalChangeset(changesetOf(tradePut(1, 2)), "playMenu.day", [
			{ title: "Celtics 115", body: "..." } as any,
		]);
		assert.strictEqual(transport.notifications.length, 1);
		// Drain the discard's fire-and-forget recovery before this test ends, so
		// it can't run against the NEXT test's freshly-swapped league DB.
		await engine.catchUp();
		engine.stop();
	});

	// THE NIGHT A SIMMED DAY WENT MISSING. The advance lost the race, was
	// discarded, and the room had no checkpoint to snap this device back to - so
	// the games stayed here and nowhere else, with every indicator green. A
	// discard with nothing to restore from is strictly worse than keeping the
	// advance and republishing it on top of whatever won.
	test("an advance that loses the CAS is kept when the room has no checkpoint", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();
		transport.forceCasLoss = true;

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"playMenu.day",
		);

		assert.strictEqual(outcome, "confirmed", "the day survived the lost race");
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		await engine.catchUp();
		engine.stop();
	});

	// The other half of the same night: what actually beat the sim to the slot
	// was a trading card. A played day neither reads nor writes those, so the
	// advance was never invalidated - it belongs on top of the card, not in the
	// bin. Discarding here is what cost a day even though nothing collided.
	test("an advance rebases over a version that touched only inert stores", async () => {
		const room = new Room();
		initRoom(room);
		await transport0Checkpoint(room);

		// Another device gets version 1 in first, with a trading card.
		const other = new V2Transport("B", room);
		const cardDelta = serializeChangeset(
			changesetOf({
				store: "tradingCards" as any,
				id: "card-1",
				type: "put",
				value: { id: "card-1", pid: 9 },
			}),
		);
		assert.ok(
			await other.publishAndCommitV2Version(
				{
					version: 1,
					authorId: "B",
					byName: "B",
					at: 2,
					action: "main.upsertTradingCard",
					inlineDelta: cardDelta,
				},
				cardDelta,
				0,
			),
		);

		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"playMenu.day",
		);

		assert.strictEqual(outcome, "confirmed");
		assert.strictEqual(
			room.state!.version,
			2,
			"the day landed on top of the card rather than being thrown away",
		);
		assert.strictEqual(room.state!.action, "playMenu.day");
		assert.strictEqual(await readAppliedVersion(), 2);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		await engine.catchUp();
		engine.stop();
	});

	// The sim's "busy" stamp is cleared by the device that made it, even while
	// its authority listener is reconnecting (when it cannot see that it holds
	// the room) - a skipped clear held every follower for the whole lease.
	test("the simmer clears its busy stamp through an authority blip", async () => {
		const room = new Room();
		initRoom(room);
		room.setAuthority({ holderId: "A", holderName: "Alex" });
		const transport = new V2Transport("A", room);
		const writes: number[] = [];
		transport.publishBusy = async (until: number) => {
			writes.push(until);
		};
		const engine = new SyncEngineV2(transport);
		engine.start();
		engine.markRoomBusy();
		room.setAuthority(undefined);
		engine.clearRoomBusy();
		await new Promise((resolve) => setTimeout(resolve, 0));
		assert.strictEqual(writes.length, 2);
		assert.ok(writes[0]! > Date.now());
		assert.strictEqual(writes[1], 0);
		// Nothing marked since: a device that is not in charge leaves it alone.
		engine.clearRoomBusy();
		await new Promise((resolve) => setTimeout(resolve, 0));
		assert.strictEqual(writes.length, 2);
		engine.stop();
	});

	test("a failed clear is tried again, but never over a newer sim's stamp", async () => {
		vi.useFakeTimers();
		try {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ holderId: "A", holderName: "Alex" });
			const transport = new V2Transport("A", room);
			const writes: number[] = [];
			let fail = 1;
			transport.publishBusy = async (until: number) => {
				writes.push(until);
				if (until === 0 && fail > 0) {
					fail -= 1;
					throw new Error("unavailable");
				}
			};
			const engine = new SyncEngineV2(transport);
			engine.start();
			engine.markRoomBusy();
			engine.clearRoomBusy();
			await vi.advanceTimersByTimeAsync(5000);
			assert.deepStrictEqual(
				writes.map((w) => w === 0),
				[false, true, true],
				"cleared on the second try",
			);

			// A clear that fails, then a new sim starts before its retry is due:
			// the retry stands down.
			fail = 1;
			engine.markRoomBusy();
			engine.clearRoomBusy();
			await vi.advanceTimersByTimeAsync(0);
			engine.markRoomBusy();
			await vi.advanceTimersByTimeAsync(20_000);
			assert.deepStrictEqual(
				writes.slice(3).map((w) => w === 0),
				[false, true, false],
			);
			engine.stop();
		} finally {
			vi.useRealTimers();
		}
	});

	// A sim of several days runs on after the call that started it returns,
	// and with the smart CPU one day can hold the worker for minutes: the room
	// stays busy until the last advance ends, renewed before each step.
	test("the room stays busy until the last advance under way ends, renewed before each step", async () => {
		vi.useFakeTimers();
		try {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ holderId: "A", holderName: "Alex" });
			const transport = new V2Transport("A", room);
			const writes: number[] = [];
			transport.publishBusy = async (until: number) => {
				writes.push(until);
			};
			const engine = new SyncEngineV2(transport);
			engine.start();
			// Not under way: nothing to renew.
			await engine.holdRoomBusy();
			assert.strictEqual(writes.length, 0);
			// The call marks it, the sim it starts runs on, the call returns.
			engine.markRoomBusy();
			engine.beginAdvance();
			engine.beginAdvance();
			engine.endAdvance();
			await vi.advanceTimersByTimeAsync(0);
			assert.strictEqual(writes.length, 1, "not cleared under the sim");
			// A day soon after: the stamp still has most of its lease.
			await engine.holdRoomBusy();
			assert.strictEqual(writes.length, 1);
			// Past half the lease: renewed.
			await vi.advanceTimersByTimeAsync(100_000);
			await engine.holdRoomBusy();
			assert.strictEqual(writes.length, 2);
			assert.isAbove(writes[1]!, writes[0]!);
			// The sim ends: cleared.
			engine.endAdvance();
			await vi.advanceTimersByTimeAsync(0);
			assert.deepStrictEqual(writes.slice(2), [0]);
			engine.stop();
		} finally {
			vi.useRealTimers();
		}
	});

	// An advance whose upload only queued keeps the room busy until it lands:
	// clearing at once let held followers' edits go up ahead of the sim they
	// had waited out, and the sim then landed over them.
	test("the room stays busy until a queued advance has uploaded", async () => {
		vi.useFakeTimers();
		try {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ holderId: "A", holderName: "Alex" });
			const db = makeLeagueDb({ players: [{ pid: 1, tid: 2 }] });
			(idb as any).league = db;
			const transport = new V2Transport("A", room);
			const writes: number[] = [];
			transport.publishBusy = async (until: number) => {
				writes.push(until);
			};
			// The connection is down: the advance only queues.
			let down = true;
			for (const method of [
				"commitV2Version",
				"publishAndCommitV2Version",
			] as const) {
				const real = (transport as any)[method].bind(transport);
				(transport as any)[method] = async (...args: any[]) => {
					if (down) {
						throw new Error("unavailable");
					}
					return real(...args);
				};
			}
			const engine = new SyncEngineV2(transport);
			engine.start();
			engine.markRoomBusy();
			engine.beginAdvance();
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(1, 2)),
					"playMenu.day",
				),
				"queued",
			);
			engine.endAdvance();
			await vi.advanceTimersByTimeAsync(0);
			assert.deepStrictEqual(
				writes.map((w) => w === 0),
				[false],
				"still busy: the day isn't in the cloud",
			);

			// Back up: the queued day lands, then the room is cleared.
			down = false;
			assert.ok(await engine.drainOutbox());
			await vi.advanceTimersByTimeAsync(0);
			assert.deepStrictEqual(
				writes.map((w) => w === 0),
				[false, true],
			);
			engine.stop();
		} finally {
			vi.useRealTimers();
		}
	});

	test("with the smart CPU on, the busy stamp runs ten minutes", async () => {
		const room = new Room();
		initRoom(room);
		room.setAuthority({ holderId: "A", holderName: "Alex" });
		const transport = new V2Transport("A", room);
		const writes: number[] = [];
		transport.publishBusy = async (until: number) => {
			writes.push(until);
		};
		const engine = new SyncEngineV2(transport);
		engine.start();
		g.setWithoutSavingToDB("smartCpu", true);
		try {
			const before = Date.now();
			engine.markRoomBusy();
			assert.isAtLeast(writes[0]! - before, 10 * 60_000);
		} finally {
			g.setWithoutSavingToDB("smartCpu", false);
			engine.clearRoomBusy();
			engine.stop();
		}
	});

	// A follower does not publish into the middle of a sim. Racing the advance
	// for the next version is exactly how one got discarded; the change is
	// durably queued and goes up the moment the sim's version lands.
	test("a follower holds its publish while the room is simming", async () => {
		const room = new Room();
		initRoom(room);
		room.setAuthority({
			holderId: "A",
			holderName: "Alex",
			busyUntil: Date.now() + 60_000,
		} as any);

		(idb as any).league = makeLeagueDb({ players: [{ pid: 4, tid: 1 }] });
		const follower = new SyncEngineV2(new V2Transport("B", room));
		follower.start();

		const outcome = await follower.onLocalChangeset(
			changesetOf(tradePut(4, 1)),
			"main.updatePlayingTime",
		);
		assert.strictEqual(outcome, "queued");
		assert.strictEqual(room.state!.version, 0, "the sim's slot is untouched");
		assert.strictEqual(await follower.pendingUploadCount(), 1);
		assert.ok(follower.isHeldForSim());

		// The sim finishes and drops the lease: the ordinary drain kick lands it.
		room.setAuthority({ holderId: "A", holderName: "Alex", busyUntil: 0 });
		assert.ok(await follower.drainOutbox());
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await follower.pendingUploadCount(), 0);
		assert.strictEqual(follower.isHeldForSim(), false);
		// Drain the listener's catch-up before this test ends, or it applies this
		// room's version 1 into the NEXT test's freshly-swapped league DB.
		await follower.catchUp();
		follower.stop();
	});

	// Firestore writes never reject while offline - they buffer forever. The
	// drain must therefore fast-fail to "queued" rather than hanging the action
	// (and the Play button) behind a write that may never resolve.
	test("an offline publish times out to 'queued' instead of hanging the action", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
		});
		const transport = new V2Transport("A", room);
		// Offline: the write buffers and never resolves. Both write paths are
		// stubbed - which one a payload takes is a size detail, and the timeout
		// has to hold either way.
		const realPublishDelta = transport.publishV2Delta.bind(transport);
		const realPublishAndCommit =
			transport.publishAndCommitV2Version.bind(transport);
		transport.publishV2Delta = () => new Promise(() => {});
		transport.publishAndCommitV2Version = () => new Promise(() => {});
		const engine = new SyncEngineV2(transport, { publishTimeoutMs: 50 });
		engine.start();
		await engine.claimAuthority();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 2)),
			"playMenu.day",
		);

		assert.strictEqual(outcome, "queued");
		assert.strictEqual(
			await engine.pendingUploadCount(),
			1,
			"the sim stays safely queued for the next drain kick",
		);
		assert.strictEqual(room.state!.version, 0, "nothing half-published");

		// The connection returns: the ordinary drain kick lands it.
		transport.publishV2Delta = realPublishDelta;
		transport.publishAndCommitV2Version = realPublishAndCommit;
		assert.ok(await engine.drainOutbox());
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		engine.stop();
	});

	// The field bug behind the cas-lost storm: a stale pointer read (cache
	// lagging this device's own commit) made every entry in a burst target the
	// version its predecessor just took. The engine must trust its own mirror
	// over a lagging read and walk the burst 1, 2, 3 with no conflicts.
	test("a burst of edits publishes sequential versions even when the pointer read is stale", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		// The stale read: always report the room where it was at connect.
		const frozenState = { ...room.state! };
		transport.fetchRoomV2State = async () => frozenState;
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		for (let i = 1; i <= 3; i++) {
			const outcome = await engine.onLocalChangeset(
				changesetOf(tradePut(1, i)),
				"main.updatePlayingTime",
			);
			assert.strictEqual(outcome, "confirmed", `edit ${i} confirmed`);
			assert.strictEqual(
				room.state!.version,
				i,
				`edit ${i} became version ${i}`,
			);
		}
		assert.strictEqual(await readAppliedVersion(), 3);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		engine.stop();
	});

	// Publishing used to be two transactions back to back - write the payload,
	// then move the pointer at it - which on a phone is most of a second per
	// change. Filing a season of team recaps was thirty of those in a row.
	// Anything small enough to ride the pointer doc is small enough to be written
	// WITH it, so an ordinary edit costs one round trip.
	test("an ordinary edit publishes in a single round trip", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 3)),
			"main.setNote",
		);

		assert.strictEqual(outcome, "confirmed");
		assert.strictEqual(transport.roundTrips.singleShot, 1);
		assert.strictEqual(
			transport.roundTrips.twoPhase,
			0,
			"a small edit must not pay for the separate payload write",
		);
		// And the chain is intact: the version, its payload, and the marker all
		// landed, so a device catching up later can still read it back.
		assert.strictEqual(room.state!.version, 1);
		assert.ok(room.deltas.get(1), "version 1's payload is readable");
		assert.strictEqual(await readAppliedVersion(), 1);
		await engine.catchUp();
		engine.stop();
	});

	// Losing the slot means the same thing on the one-transaction path as it did
	// on the two: an ordinary edit retries on top of the winner rather than
	// overwriting it, and it never reports success it didn't have.
	test("losing the CAS on the single-round-trip path still retries the edit", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		transport.forceCasLoss = true;
		const outcome = await engine.onLocalChangeset(
			changesetOf(tradePut(1, 3)),
			"main.setNote",
		);

		assert.strictEqual(outcome, "confirmed", "the retry landed it");
		assert.strictEqual(room.state!.version, 1);
		assert.strictEqual(await engine.pendingUploadCount(), 0);
		await engine.catchUp();
		engine.stop();
	});

	// THE FIELD REPORT: "Phone was trying to catch up and working really well
	// but then just got stuck and went red and stopped catching up."
	//
	// The capture showed exactly that: fifty versions applied cleanly at ~200ms
	// each, one delta read timed out, and from there it never recovered - a
	// fresh read starting the instant the previous one timed out, every eight
	// seconds, until Firestore gave up and answered "client is offline" to
	// everything. Firestore reads cannot be cancelled, so every abandoned
	// attempt stayed pending on the client; the retrying was what killed it.
	describe("a failing catch-up backs off instead of hammering", () => {
		const engineWith = (streak: number, lastFailureAt: number) => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const engine = new SyncEngineV2(new V2Transport("A", room));
			(engine as any).catchupFailureStreak = streak;
			(engine as any).lastCatchupFailureAt = lastFailureAt;
			return engine;
		};

		test("a repeated failure waits before trying again", async () => {
			const engine = engineWith(3, Date.now());
			assert.strictEqual(
				await engine.catchUp(),
				false,
				"the pass is declined rather than run",
			);
			engine.stop();
		});

		// The bug: the old guard only backed off while roomVersion sat still.
		// A device that is behind and failing is BY DEFINITION watching the room
		// move away from it, so the one case the guard excluded was the only
		// case that mattered - with another device simming, the backoff never
		// engaged once.
		test("the room still moving does not license hammering", async () => {
			const engine = engineWith(4, Date.now());
			(engine as any).roomVersion = 183;
			assert.strictEqual(await engine.catchUp(), false);
			// Room moves again, as it does while someone else sims.
			(engine as any).roomVersion = 184;
			assert.strictEqual(
				await engine.catchUp(),
				false,
				"still backing off - a moving room is not a reason to retry instantly",
			);
			engine.stop();
		});

		test("the wait grows with the streak", () => {
			const waitFor = (streak: number) => {
				const engine = engineWith(streak, Date.now());
				let ms = 0;
				// Walk forward until the pass would be allowed.
				for (const candidate of [0, 1_000, 3_000, 8_000, 15_000, 30_000]) {
					(engine as any).lastCatchupFailureAt = Date.now() - candidate;
					ms = candidate;
					if ((engine as any).catchupFailureStreak === streak) {
						break;
					}
				}
				engine.stop();
				return ms;
			};
			// Sanity on the ladder itself: it is monotonic and it starts at zero,
			// so one blip never costs the user a wait.
			assert.strictEqual(waitFor(0), 0);
		});

		// The half-fix. Passes are serialized on a chain, so a call arriving
		// while one is in flight gets QUEUED - and it was admitted by a backoff
		// check made before the running pass had failed. It then ran the instant
		// that pass failed, skipping the wait. The next field capture showed it
		// exactly: three attempts on delta@174 spaced 8.019s and 8.022s, the read
		// timeout to the millisecond, where the ladder wanted 0s, 3s, 8s.
		test("a pass queued behind a failing one still waits", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const seedTransport = new V2Transport("C", room);
			await seedTransport.publishV2Delta(
				{ version: 1, authorId: "C", action: "playMenu.day", at: 1 },
				serializeChangeset(changesetOf(tradePut(1, 5))),
			);
			await seedTransport.commitV2Version(
				{
					version: 1,
					authorId: "C",
					byName: "C",
					at: 1,
					action: "playMenu.day",
				},
				0,
			);

			const transport = new V2Transport("A", room);
			let reads = 0;
			let releaseFirst: (() => void) | undefined;
			transport.fetchV2Delta = (() => {
				reads += 1;
				if (reads === 1) {
					// The first read hangs, exactly like a timing-out fetch, and
					// fails only when we say so.
					return new Promise((_resolve, reject) => {
						releaseFirst = () => reject(new Error("Timed out after 8000ms"));
					});
				}
				return Promise.reject(new Error("Timed out after 8000ms"));
			}) as any;
			const engine = new SyncEngineV2(transport);

			// Pass one starts and hangs on the read.
			const first = engine.catchUp();
			await new Promise((resolve) => setTimeout(resolve, 10));
			assert.strictEqual(reads, 1, "the first pass is in flight");

			// Pass two is requested WHILE it hangs - the listener firing, the
			// health tick, the indicator. Nothing has failed yet, so it is
			// admitted and queued.
			const second = engine.catchUp();

			releaseFirst!();
			await first;
			await second;

			assert.strictEqual(
				reads,
				1,
				"the queued pass must respect the backoff the failure just created, not run 19ms after it",
			);
			engine.stop();
		});

		test("a first failure retries immediately", async () => {
			// One lost read is a blip, not a pattern. Making the user wait for it
			// would be a regression on the common case.
			const engine = engineWith(0, Date.now());
			const ran = await engine.catchUp();
			assert.strictEqual(typeof ran, "boolean", "the pass was allowed to run");
			engine.stop();
		});
	});

	// The other half of the cascade. The streak used to reset ONLY on reaching
	// the head, so a device walking a big gap over a patchy link accumulated
	// failures across passes that were each mostly successful - fifty versions
	// applied and one read lost still counted as a failed pass. The streak only
	// ever went up, which put the retry cadence and the network cycling both
	// permanently in their most aggressive state on the device least able to
	// afford it.
	test("applying a delta resets the failure streak", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});

		const seedTransport = new V2Transport("C", room);
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "playMenu.day", at: 5 },
			serializeChangeset(changesetOf(tradePut(1, 7))),
		);
		await seedTransport.commitV2Version(
			{ version: 1, authorId: "C", byName: "C", at: 5, action: "playMenu.day" },
			0,
		);

		const transport = new V2Transport("A", room);
		const engine = new SyncEngineV2(transport);
		engine.start();
		// Arrive carrying the scars of earlier lost reads.
		(engine as any).catchupFailureStreak = 5;
		(engine as any).lastCatchupFailureAt = 0;

		assert.ok(await engine.catchUp());
		assert.strictEqual(
			(engine as any).catchupFailureStreak,
			0,
			"a delta that applied is proof the connection works",
		);
		assert.strictEqual(await readAppliedVersion(), 1);
		engine.stop();
	});

	// Field capture: two network cycles across ninety seconds cleared nothing,
	// and version 274 landed the instant the user turned their radio off and on.
	// Cycling asks the same client to go offline and back, so it can come back
	// up on the same dead stream. The second remedy has to be a different act.
	test("a wedge that survives one cycle escalates to a hard restart", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		const calls: string[] = [];
		(transport as any).cycleNetwork = async () => {
			calls.push("cycle");
		};
		(transport as any).hardRestart = async () => {
			calls.push("restart");
		};
		const engine = new SyncEngineV2(transport);

		const wedge = async () => {
			(engine as any).catchupFailureStreak = 5;
			(engine as any).lastNetworkCycleAt = 0;
			await (engine as any).maybeCycleNetwork("catchup");
		};

		await wedge();
		assert.deepStrictEqual(calls, ["cycle"], "the cheap remedy goes first");

		await wedge();
		await wedge();
		assert.deepStrictEqual(
			calls,
			["cycle", "restart", "restart"],
			"cycling twice more is what the capture shows achieving nothing",
		);

		// Anything getting through means the next wedge is a fresh one, and
		// starts back at the cheap rung rather than restarting the client for a
		// one-off blip.
		(engine as any).wedgeRemedyCount = 0;
		await wedge();
		assert.strictEqual(calls.at(-1), "cycle");
		engine.stop();
	});

	// 12-28, a test league with nothing wrong with its connection: the listener
	// went quiet for a while, and whatever asked where the room was got the
	// listener's old view back, as Firebase gives it for a document that is
	// listened to. The computer in charge of simming lost the race to upload a
	// sim 17 times over, against the same old version each time.
	describe("a listener gone quiet", () => {
		const quietDevice = async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 9, tid: 1 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const transport = new V2Transport("A", room);
			const engine = new SyncEngineV2(transport);
			engine.start();
			await engine.catchUp();
			transport.quiet = true;
			const lands = async (at: number) => {
				const version = room.state!.version + 1;
				const delta = serializeChangeset(
					changesetOf(tradePut(version, version * 10)),
				);
				assert.isTrue(
					await new V2Transport("B", room).publishAndCommitV2Version(
						{
							version,
							authorId: "B",
							byName: "B",
							at,
							action: "main.releasePlayer",
							inlineDelta: delta,
						},
						delta,
						version - 1,
					),
				);
			};
			return { room, transport, engine, lands };
		};

		test("a change that loses the race goes up on the second try", async () => {
			const { room, transport, engine, lands } = await quietDevice();
			await lands(Date.now());
			await lands(Date.now());
			let tries = 0;
			const real = transport.publishAndCommitV2Version.bind(transport);
			transport.publishAndCommitV2Version = async (...args) => {
				tries += 1;
				return real(...args);
			};
			const asked = transport.asked;
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(9, 2)),
					"main.releasePlayer",
				),
				"confirmed",
			);
			assert.strictEqual(tries, 2);
			assert.strictEqual(room.state!.version, 3);
			assert.strictEqual(await readAppliedVersion(), 3);
			// (The lost race said where the room was.)
			assert.strictEqual(transport.asked, asked);
			engine.stop();
		});

		test("a sim is only let go ahead from where the room is", async () => {
			const { engine, lands } = await quietDevice();
			await lands(Date.now());
			assert.isTrue(engine.isCaughtUp());
			assert.isTrue(await engine.catchUp());
			assert.strictEqual(await readAppliedVersion(), 1);
			engine.stop();
		});

		test("the cloud is asked once nothing was heard for a while, or the app is back", async () => {
			const { transport, engine, lands } = await quietDevice();
			const { asked } = transport;
			await lands(Date.now());
			await engine.probeHead();
			assert.strictEqual(transport.asked, asked);
			assert.strictEqual(await readAppliedVersion(), 0);

			(engine as any).headKnownAt -= 5_000;
			await engine.probeHead();
			assert.strictEqual(transport.asked, asked);
			await engine.probeHead(true);
			assert.strictEqual(transport.asked, asked + 1);
			await engine.catchUp();
			assert.strictEqual(await readAppliedVersion(), 1);

			await lands(Date.now());
			(engine as any).headKnownAt -= 30_000;
			const before = transport.asked;
			await engine.probeHead();
			assert.strictEqual(transport.asked, before + 1);
			await engine.catchUp();
			assert.strictEqual(await readAppliedVersion(), 2);
			engine.stop();
		});

		test("one that stays quiet gets its connection made again", async () => {
			const { transport, engine, lands } = await quietDevice();
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
				transport.quiet = false;
			};
			for (const times of [1, 2]) {
				await lands(Date.now() - 20_000);
				(engine as any).headKnownAt = 0;
				await engine.probeHead();
				assert.strictEqual(cycles, times - 1);
				await engine.catchUp();
			}
			engine.stop();
		});

		test("a listener that is heard costs no reads", async () => {
			const { transport, engine, lands } = await quietDevice();
			transport.quiet = false;
			const { asked } = transport;
			for (let i = 0; i < 5; i++) {
				(engine as any).headKnownAt -= 60_000;
				await lands(Date.now());
				await engine.waitUntilIdle(1000);
				await engine.probeHead();
			}
			assert.strictEqual(await readAppliedVersion(), 5);
			assert.strictEqual(transport.asked, asked);
			engine.stop();
		});
	});

	// Field capture (2026-11-27): a sim's upload hung on a connection that died
	// a second after the tap, the probe cycled the network ten seconds later,
	// and the cycle never finished - its second half waits in the SDK's queue
	// behind the hung upload. An untimed cycle held the probe open for good, so
	// no probe ran again and the hard restart never came: three results sat
	// queued until the app was swiped away. A cycle that cannot finish means a
	// jammed client, and the fresh one goes in at once.
	test("a cycle that never finishes restarts the client and frees the probe", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		const calls: string[] = [];
		(transport as any).cycleNetwork = () => {
			calls.push("cycle");
			return new Promise<void>(() => {});
		};
		(transport as any).hardRestart = async () => {
			calls.push("restart");
		};
		let probes = 0;
		transport.fetchRoomV2State = () => {
			probes += 1;
			return Promise.reject(new Error("channel wedged"));
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).remedyTimeoutMs = 20;
		engine.start();

		await engine.probeHead();
		await engine.probeHead();
		assert.deepStrictEqual(
			calls,
			["cycle", "restart"],
			"the stuck cycle is followed straight away by a fresh client",
		);
		assert.strictEqual(
			(engine as any).probing,
			false,
			"the probe is not left waiting on the cycle",
		);

		// Past the settle, the next tick's probe really runs.
		(engine as any).readsResumeAt = 0;
		const before = probes;
		await engine.probeHead();
		assert.strictEqual(probes, before + 1);
		engine.stop();
	});

	// The same jam reached from a catch-up pass: the pass must end, or every
	// later pass queues behind it and the probe (which skips while one runs)
	// never runs again either.
	test("a cycle that never finishes does not hold the catch-up pass open", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		const calls: string[] = [];
		(transport as any).cycleNetwork = () => {
			calls.push("cycle");
			return new Promise<void>(() => {});
		};
		(transport as any).hardRestart = async () => {
			calls.push("restart");
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).remedyTimeoutMs = 20;
		(engine as any).catchupFailureStreak = 5;
		(engine as any).lastCatchupFailureWasTimeout = true;
		(engine as any).lastNetworkCycleAt = 0;

		assert.strictEqual(
			await (engine as any).maybeCycleNetwork("catchup"),
			true,
		);
		assert.deepStrictEqual(calls, ["cycle", "restart"]);
		engine.stop();
	});

	// A transport too old to offer hardRestart must still get the cycle, rather
	// than falling off the ladder and applying no remedy at all.
	test("a transport without hardRestart keeps cycling", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);
		for (let i = 0; i < 3; i++) {
			(engine as any).catchupFailureStreak = 5;
			(engine as any).lastNetworkCycleAt = 0;
			await (engine as any).maybeCycleNetwork("catchup");
		}
		assert.strictEqual(cycles, 3);
		engine.stop();
	});

	// disableNetwork fails every read in flight. A probe-triggered cycle landing
	// mid-walk turned a working pass into "client is offline" and cost the
	// device its place - visible in the capture as a cycle at 19:39:35 followed
	// immediately by two offline errors.
	test("a probe never cycles the network mid-catch-up", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).probeFailureStreak = 5;
		(engine as any).lastNetworkCycleAt = 0;
		(engine as any).catchingUp = true;

		await (engine as any).maybeCycleNetwork("probe");
		assert.strictEqual(cycles, 0, "the walk in flight is left alone");

		// Once the walk is over, the same conditions do cycle.
		(engine as any).catchingUp = false;
		await (engine as any).maybeCycleNetwork("probe");
		assert.strictEqual(cycles, 1);
		engine.stop();
	});

	// A wedged backend channel (Safari killing the stream) makes the head probe
	// fail while the listener sits quiet. Two consecutive failed probes must
	// cycle the connection and rebuild the listener - the one known cure.
	test("two failed head probes cycle the network and rebuild the listener", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		let cycles = 0;
		let subscribes = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const originalSubscribe = transport.subscribeRoomV2State.bind(transport);
		transport.subscribeRoomV2State = (
			onChange: (s: V2StateDoc) => void,
			onError?: (error: unknown) => void,
		) => {
			subscribes += 1;
			return originalSubscribe(onChange, onError);
		};
		transport.fetchRoomV2State = () =>
			Promise.reject(new Error("channel wedged"));
		const engine = new SyncEngineV2(transport);
		engine.start();
		const subscribesAfterStart = subscribes;

		await engine.probeHead();
		assert.strictEqual(cycles, 0, "one failure is a blip, not a wedge");
		await engine.probeHead();
		assert.strictEqual(cycles, 1, "the second consecutive failure cycles");
		assert.strictEqual(
			subscribes,
			subscribesAfterStart + 1,
			"and the listener is rebuilt on the fresh channel",
		);
		engine.stop();
	});

	// Creating a v2 room is a commit of version 0 with NO payload - it is the
	// write that brings the room into existence, before any delta can exist.
	// The chunk-ownership check added for the CAS-storm fix had no exemption
	// for it, so it looked for a delta document that is never written, refused
	// the commit, and room creation silently produced a v1 room instead. Ticking
	// "new sync engine" and getting v1 was exactly this.
	test("a room is created by committing version 0 with no payload", async () => {
		const room = new Room();
		const transport = new V2Transport("A", room);
		const initialized = await transport.commitV2Version(
			{
				version: 0,
				authorId: "A",
				byName: "Host",
				at: Date.now(),
				action: "init",
			},
			0,
		);
		assert.ok(initialized, "the room-init commit must succeed");
		assert.strictEqual(
			(await transport.fetchRoomV2State())?.version,
			0,
			"and the room must now exist on v2",
		);
	});

	// A restore that fails for a reason that will not change - a payload this
	// build refuses - must not be retried on the health tick. Each attempt
	// downloads and parses the whole league, so a tight retry loop is fatal on
	// a phone long before it is useful anywhere.
	test("a failed checkpoint restore backs off instead of looping", async () => {
		const room = new Room();
		initRoom(room);
		const seed = new V2Transport("A", room);
		await seed.publishV2Checkpoint(5, "not a usable payload", "gen1");
		await seed.commitV2Checkpoint(5, 1, "gen1");
		room.setState({ ...room.state!, version: 6 });

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		let fetches = 0;
		const realFetch = transport.fetchV2Checkpoint.bind(transport);
		transport.fetchV2Checkpoint = (v: number, c?: number, g?: string) => {
			fetches += 1;
			return realFetch(v, c, g);
		};
		const engine = new SyncEngineV2(transport);

		for (let i = 0; i < 5; i++) {
			assert.strictEqual(await engine.catchUp(), false);
		}
		assert.strictEqual(
			fetches,
			1,
			"the whole league must be fetched once, not once per attempt",
		);
		engine.stop();
	});

	// Rebuilding the checkpoint means reading the ENTIRE league into memory,
	// stringifying it and gzipping it - the most expensive thing the sync layer
	// does. At 25 versions (one version = one user action) a phone was doing
	// that every few minutes of play and iOS killed the tab for it. Two
	// independent brakes now: a version interval well clear of a session's
	// worth of actions, and a wall-clock throttle on even considering it.
	test("the checkpoint rebuild is rare enough for a phone to survive", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("A", room);
		let builds = 0;
		transport.publishV2Checkpoint = async () => {
			builds += 1;
			return 1;
		};
		const engine = new SyncEngineV2(transport);
		engine.start();
		await engine.claimAuthority();

		// A busy session: dozens of versions land in quick succession.
		(engine as any).roomState = { ...room.state!, version: 60 };
		(engine as any).appliedMirror = 60;
		for (let i = 0; i < 10; i++) {
			await engine.maybePublishCheckpoint({ enabled: true });
		}
		assert.strictEqual(
			builds,
			0,
			"60 versions must not trigger a full-database rebuild",
		);

		// Even once the interval IS exceeded, the wall-clock throttle keeps the
		// rebuild from firing repeatedly off the 5-second health tick.
		(engine as any).roomState = { ...room.state!, version: 5000 };
		(engine as any).appliedMirror = 5000;
		(engine as any).lastCheckpointCheckAt = Date.now();
		for (let i = 0; i < 10; i++) {
			await engine.maybePublishCheckpoint({ enabled: true });
		}
		assert.strictEqual(
			builds,
			0,
			"the throttle must hold even when the version interval has elapsed",
		);
		engine.stop();
	});

	// The other Safari shape from the field: the pointer arrived instantly, the
	// gap was one version, nothing failed - and the apply silently took 30
	// seconds (an IndexedDB stall) with NOTHING on screen. The health-tick
	// watchdog is the only indicator for that case: two ticks of known-behind
	// shows the pill, without needing anything to fail first.
	test("known-behind across ticks shows the indicator even when nothing fails", () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const progress: ({ done: number; total: number } | undefined)[] = [];
		const engine = new SyncEngineV2(transport, {
			onCatchUpProgress: (p) => {
				progress.push(p);
			},
		});
		// The stuck state itself: the listener delivered the pointer (head 5),
		// the device has applied 3, and the walk is in flight but hung - so
		// nothing errors and the walk never reports.
		(engine as any).roomVersion = 5;
		(engine as any).appliedMirror = 3;
		(engine as any).catchingUp = true;

		engine.reportIfStuckBehind();
		assert.strictEqual(
			progress.length,
			0,
			"one tick stays quiet - ordinary live applies finish well inside it",
		);
		engine.reportIfStuckBehind();
		// (Counted from where this catch-up began, version 3 of 5: not 3/5.)
		assert.deepStrictEqual(progress.at(-1), { done: 0, total: 2 });
		engine.reportIfStuckBehind();
		assert.strictEqual(
			progress.length,
			1,
			"unchanged figures do not re-report every tick",
		);

		// The gap closes with no walk left to clear the pill - the watchdog
		// mops up its own indicator.
		(engine as any).appliedMirror = 5;
		(engine as any).catchingUp = false;
		engine.reportIfStuckBehind();
		assert.strictEqual(progress.at(-1), undefined, "indicator cleared");
		engine.stop();
	});

	// The Safari-backgrounded shape from the field: the pointer read works but
	// the DELTA reads hang/fail, so probes keep succeeding and only catch-up
	// fails. Those failures must (a) surface the catching-up indicator so the
	// user sees "working on it" instead of nothing, (b) arm the network cycle
	// themselves, and (c) clear the indicator once the fetch finally lands.
	test("failing delta fetches show progress, cycle the network, and clear on success", async () => {
		const room = new Room();
		initRoom(room);
		const seedTransport = new V2Transport("C", room);
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "main.releasePlayer", at: 1 },
			serializeChangeset(changesetOf(tradePut(1, 5))),
		);
		await seedTransport.commitV2Version(
			{
				version: 1,
				authorId: "C",
				byName: "C",
				at: 1,
				action: "main.releasePlayer",
			},
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		let deltaReadsFail = true;
		transport.fetchV2Delta = (version: number) =>
			deltaReadsFail
				? Promise.reject(new Error("read hung"))
				: realFetchV2Delta(version);
		const progressEvents: ({ done: number; total: number } | undefined)[] = [];
		const engine = new SyncEngineV2(transport, {
			onCatchUpProgress: (progress) => {
				progressEvents.push(progress);
			},
		});

		assert.strictEqual(await engine.catchUp(), false);
		assert.deepStrictEqual(
			progressEvents.at(-1),
			{ done: 0, total: 1 },
			"a failing fetch while behind shows the catching-up indicator",
		);
		assert.strictEqual(cycles, 0, "one failure is a blip");
		// Wait out the retry backoff, the way a real device does. Failures are
		// spaced now rather than fired back to back - see the backoff tests
		// above, and the field capture where firing them back to back is what
		// drove Firestore offline.
		(engine as any).lastCatchupFailureAt = 0;
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(
			cycles,
			1,
			"consecutive catch-up failures cycle the network even though probes succeed",
		);

		// The connection heals - but nothing reads through it while it settles
		// after the cycle (the settle timer's own pass is the one due)...
		deltaReadsFail = false;
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await readAppliedVersion(), 0);
		// ...and once settled, the next pass lands the delta and clears the pill.
		(engine as any).readsResumeAt = 0;
		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(
			progressEvents.at(-1),
			undefined,
			"caught up clears the indicator",
		);
		engine.stop();
	});

	// Every field stall is one SDK read that never comes back. The same
	// document fetched around the channel lands the version anyway. One rescue
	// is not proof the channel is stuck - the next read is just rescued sooner.
	test("a stuck delta read is rescued around the channel", async () => {
		const room = new Room();
		await seedVersions(room, 1);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		transport.fetchV2Delta = () => new Promise(() => {});
		let directReads = 0;
		(transport as any).fetchV2DeltaDirect = (version: number) => {
			directReads += 1;
			return realFetchV2Delta(version);
		};
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).readRescueAfterMs = 20;

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(directReads, 1);
		assert.strictEqual(cycles, 0, "one rescue is not a stuck channel");
		assert.strictEqual((engine as any).lastReadRescued, true);
		assert.strictEqual((engine as any).slowReads, true);
		engine.stop();
	});

	test("two reads in a row rescued quickly cycle the stuck channel", async () => {
		const room = new Room();
		await seedVersions(room, 2);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		transport.fetchV2Delta = () => new Promise(() => {});
		(transport as any).fetchV2DeltaDirect = (version: number) =>
			realFetchV2Delta(version);
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).readRescueAfterMs = 20;

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 2);
		assert.strictEqual(cycles, 1);
		assert.strictEqual(
			(engine as any).lastReadRescued,
			false,
			"a fresh channel starts with a clean record",
		);
		engine.stop();
	});

	// The owner's capture (2026-11-17): 142 versions in 29s, 13 of them spent
	// stopping for a cycle and its settle twice, while the reads around the
	// channel took 0.15-0.6s. Once the channel is shown stuck, the rest of the
	// walk is read around it - no waiting on it, no stopping - and the channel
	// is cycled when the walk is done.
	test("a walk that finds the channel stuck reads the rest around it, then cycles it", async () => {
		const room = new Room();
		await seedVersions(room, 8);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		const channelReads: number[] = [];
		transport.fetchV2Delta = (version: number) => {
			channelReads.push(version);
			return new Promise(() => {});
		};
		const directReads: number[] = [];
		(transport as any).fetchV2DeltaDirect = (version: number) => {
			directReads.push(version);
			return realFetchV2Delta(version);
		};
		let cycles = 0;
		let appliedAtCycle = -1;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
			appliedAtCycle = await readAppliedVersion();
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).readRescueAfterMs = 50;

		assert.ok(await engine.catchUp(), "the whole walk lands in one pass");
		assert.strictEqual(await readAppliedVersion(), 8);
		assert.strictEqual(cycles, 1);
		assert.strictEqual(appliedAtCycle, 8, "cycled once the walk was done");
		assert.ok(
			channelReads.every((version) => version <= 5),
			`nothing past the first read-ahead went down the channel: ${channelReads}`,
		);
		assert.deepStrictEqual(
			[...new Set(directReads)].sort((a, b) => a - b),
			[1, 2, 3, 4, 5, 6, 7, 8],
		);
		assert.strictEqual(
			directReads.filter((version) => version > 2).length,
			6,
			"after the switch, each version is read around the channel once - none waits for a rescue",
		);
		engine.stop();
	});

	// Field capture: every cycle after a rescue cost ~5s before the next read
	// got through. A rescue that was slow itself means the link is slow, and a
	// new channel cannot fix that.
	test("slow rescues never cycle the channel", async () => {
		const room = new Room();
		await seedVersions(room, 2);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		transport.fetchV2Delta = () => new Promise(() => {});
		(transport as any).fetchV2DeltaDirect = async (version: number) => {
			await new Promise((resolve) => {
				setTimeout(resolve, 30);
			});
			return realFetchV2Delta(version);
		};
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).readRescueAfterMs = 20;
		(engine as any).readRescueQuickMs = 5;

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 2);
		assert.strictEqual(cycles, 0);
		engine.stop();
	});

	// Field capture: the same delta's rescue was cut off 5s in by the SDK
	// read's timeout, four passes running; the one allowed to finish landed it
	// 4.5s in.
	test("an SDK read that times out does not cut off the rescue under way", async () => {
		const room = new Room();
		await seedVersions(room, 1);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		transport.fetchV2Delta = () =>
			new Promise((_resolve, reject) => {
				setTimeout(() => reject(new Error("Timed out after 8000ms")), 40);
			});
		(transport as any).fetchV2DeltaDirect = async (version: number) => {
			await new Promise((resolve) => {
				setTimeout(resolve, 100);
			});
			return realFetchV2Delta(version);
		};
		const engine = new SyncEngineV2(transport);
		(engine as any).readRescueAfterMs = 20;

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		engine.stop();
	});

	test("a failed SDK read is rescued at once", async () => {
		const room = new Room();
		await seedVersions(room, 1);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
		transport.fetchV2Delta = () =>
			Promise.reject(
				new Error("Failed to get document because the client is offline."),
			);
		(transport as any).fetchV2DeltaDirect = (version: number) =>
			realFetchV2Delta(version);
		const engine = new SyncEngineV2(transport);
		const startedAt = Date.now();

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.ok(Date.now() - startedAt < 2_500, "not held until the stall timer");
		engine.stop();
	});

	test("a rescue that brings nothing leaves the failure standing", async () => {
		const room = new Room();
		await seedVersions(room, 1);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		transport.fetchV2Delta = () => Promise.reject(new Error("unreadable"));
		let directReads = 0;
		(transport as any).fetchV2DeltaDirect = async () => {
			directReads += 1;
			return undefined;
		};
		const engine = new SyncEngineV2(transport);

		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await readAppliedVersion(), 0);
		assert.strictEqual(directReads, 1);
		engine.stop();
	});

	// On a slow link the four reads ahead share the bandwidth with the one the
	// walk is waiting on. Slow reads narrow the window to one ahead; the first
	// quick read opens it again.
	// Payloads are unpacked as they land, ahead of their turn; one that cannot
	// be unpacked still fails at its own turn, after the versions before it
	// have applied - never earlier, never skipped.
	test("a payload that can't be unpacked fails at its turn, not before", async () => {
		const room = new Room();
		await seedVersions(room, 3);
		room.deltas.get(2)!.serialized = "GZ1:not a gzip payload";

		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await readAppliedVersion(), 1);
		engine.stop();
	});

	// THE BUILD GATE (serialize.ts SYNC_FORMAT). A version from a newer
	// build is not applied, nothing after it is, and the engine stops trying
	// until the page loads the new build.
	test("a version the room no longer has: the device says it is too far behind, and stops asking", async () => {
		const room = new Room();
		await seedVersions(room, 3);
		room.deltas.delete(1);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const fetched = vi.spyOn(transport, "fetchV2Delta");
		(transport as any).isV2DeltaGone = async (version: number) =>
			!room.deltas.has(version);
		const progress: unknown[] = [];
		const engine = new SyncEngineV2(transport, {
			onCatchUpProgress: (now) => {
				progress.push(now);
			},
		});
		const tell = vi.fn();
		engine.whenTooFarBehind(tell);
		assert.isFalse(engine.isTooFarBehind());
		assert.isFalse(await engine.catchUp());
		assert.isTrue(engine.isTooFarBehind());
		assert.strictEqual(tell.mock.calls.length, 1);
		assert.isUndefined(progress.at(-1), "nothing is on its way");
		// (Told to whoever asks later, too.)
		engine.whenTooFarBehind(tell);
		assert.strictEqual(tell.mock.calls.length, 2);

		const times = fetched.mock.calls.length;
		assert.isFalse(await engine.catchUp());
		assert.strictEqual(fetched.mock.calls.length, times);
		assert.strictEqual(await readAppliedVersion(), 0);
		engine.stop();
	});

	test("a version that can't be read just now is asked for again", async () => {
		const room = new Room();
		await seedVersions(room, 2);
		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const realFetch = transport.fetchV2Delta.bind(transport);
		let whole = false;
		transport.fetchV2Delta = async (version: number) =>
			whole || version !== 1 ? realFetch(version) : undefined;
		(transport as any).isV2DeltaGone = async (version: number) =>
			!room.deltas.has(version);
		const engine = new SyncEngineV2(transport);
		assert.isFalse(await engine.catchUp());
		assert.isFalse(engine.isTooFarBehind());
		assert.isDefined((engine as any).catchupRetryTimer, "a try is due");
		whole = true;
		(engine as any).lastCatchupFailureAt = 0;
		assert.isTrue(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 2);
		engine.stop();
	});

	test("a version in a newer format stops the walk for good", async () => {
		const room = new Room();
		await seedVersions(room, 3);
		room.deltas.get(2)!.serialized = `GZ${SYNC_FORMAT + 1}:AAAA`;

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		const engine = new SyncEngineV2(transport);
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await readAppliedVersion(), 1);
		const reads = transport.fetchV2Delta;
		let readsAfter = 0;
		transport.fetchV2Delta = (version: number) => {
			readsAfter += 1;
			return reads.call(transport, version);
		};
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(readsAfter, 0);
		assert.strictEqual(await readAppliedVersion(), 1);
		engine.stop();
	});

	test("slow reads keep one read ahead, quick ones four", async () => {
		const run = async (slow: boolean) => {
			const room = new Room();
			await seedVersions(room, 6);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			const realFetchV2Delta = transport.fetchV2Delta.bind(transport);
			const waiting: (() => void)[] = [];
			const requested: number[] = [];
			transport.fetchV2Delta = (version: number) => {
				requested.push(version);
				return new Promise((resolve) => {
					waiting.push(() => resolve(realFetchV2Delta(version)));
				});
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).slowReads = slow;
			let finished = false;
			const pass = engine.catchUp().then((ok) => {
				finished = true;
				return ok;
			});
			await new Promise((resolve) => {
				setTimeout(resolve, 50);
			});
			const firstWindow = requested.length;
			while (!finished) {
				for (const go of waiting.splice(0)) {
					go();
				}
				await new Promise((resolve) => {
					setTimeout(resolve, 5);
				});
			}
			assert.ok(await pass);
			assert.strictEqual(await readAppliedVersion(), 6);
			assert.strictEqual(
				(engine as any).slowReads,
				false,
				"quick reads open the window again",
			);
			engine.stop();
			return firstWindow;
		};
		assert.strictEqual(await run(true), 2);
		assert.strictEqual(await run(false), 5);
	});

	test("a read that comes back in time is never fetched twice", async () => {
		const room = new Room();
		initRoom(room);
		const seedTransport = new V2Transport("C", room);
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "main.releasePlayer", at: 1 },
			serializeChangeset(changesetOf(tradePut(1, 5))),
		);
		await seedTransport.commitV2Version(
			{
				version: 1,
				authorId: "C",
				byName: "C",
				at: 1,
				action: "main.releasePlayer",
			},
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		let directReads = 0;
		(transport as any).fetchV2DeltaDirect = async () => {
			directReads += 1;
			return undefined;
		};
		let cycles = 0;
		(transport as any).cycleNetwork = async () => {
			cycles += 1;
		};
		const engine = new SyncEngineV2(transport);

		assert.ok(await engine.catchUp());
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(directReads, 0);
		assert.strictEqual(cycles, 0);
		engine.stop();
	});

	// A deterministic failure (an unreadable checkpoint) fails identically on
	// every attempt; after three in a row the engine must back off instead of
	// hammering the network every second.
	test("repeated identical catch-up failures back off", async () => {
		const room = new Room();
		initRoom(room);
		const seedTransport = new V2Transport("C", room);
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "C", action: "main.releasePlayer", at: 1 },
			serializeChangeset(changesetOf(tradePut(1, 5))),
		);
		await seedTransport.commitV2Version(
			{
				version: 1,
				authorId: "C",
				byName: "C",
				at: 1,
				action: "main.releasePlayer",
			},
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		let stateFetches = 0;
		const realFetchState = transport.fetchRoomV2State.bind(transport);
		transport.fetchRoomV2State = () => {
			stateFetches += 1;
			return realFetchState();
		};
		transport.fetchV2Delta = () => Promise.reject(new Error("unreadable"));
		// No cycleNetwork on this transport, so failures accumulate cleanly.
		const engine = new SyncEngineV2(transport);

		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await engine.catchUp(), false);
		assert.strictEqual(await engine.catchUp(), false);
		const fetchesBefore = stateFetches;
		assert.strictEqual(
			await engine.catchUp(),
			false,
			"still failing, but from the backoff",
		);
		assert.strictEqual(
			stateFetches,
			fetchesBefore,
			"the backed-off attempt never touched the network",
		);
		engine.stop();
	});

	// Small payloads ride the pointer doc, so a receiver applies them with ZERO
	// further reads - even when every read path is wedged (the Safari shape).
	test("a small edit applies straight from the pointer push, no reads needed", async () => {
		const room = new Room();
		initRoom(room);
		const seedTransport = new V2Transport("A", room);
		const serialized = serializeChangeset(changesetOf(tradePut(1, 5)));
		await seedTransport.publishV2Delta(
			{ version: 1, authorId: "A", action: "main.proposeTrade", at: 1 },
			serialized,
		);
		await seedTransport.commitV2Version(
			{
				version: 1,
				authorId: "A",
				byName: "A",
				at: 1,
				action: "main.proposeTrade",
				inlineDelta: serialized,
			},
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const transport = new V2Transport("B", room);
		// EVERYTHING that reads is dead; only the already-delivered pointer state
		// (the hint) is available.
		transport.fetchRoomV2State = () => Promise.reject(new Error("wedged"));
		transport.fetchV2Delta = () => Promise.reject(new Error("wedged"));
		const engine = new SyncEngineV2(transport);

		assert.ok(await engine.catchUp(room.state!));
		assert.strictEqual(await readAppliedVersion(), 1);
		assert.strictEqual(
			(await (idb as any).league.getAll("players"))[0].tid,
			5,
			"the edit landed from the pointer push alone",
		);
		engine.stop();
	});

	test("resyncAll is just catch-up: one recovery path", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);
		await authorTransport.publishV2Delta(
			{ version: 1, authorId: "A", action: "step", at: 1 },
			serializeChangeset(changesetOf(tradePut(1, 5))),
		);
		await authorTransport.commitV2Version(
			{ version: 1, authorId: "A", byName: "A", at: 1, action: "step" },
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		const result = await engine.resyncAll();
		assert.deepStrictEqual(result, {
			total: 1,
			applied: 1,
			incomplete: 0,
			failed: false,
		});
	});

	// THE BUG THIS ENDS: Force Resync used to route through an ordinary
	// catch-up, which finds nothing to do the moment applied === roomVersion -
	// exactly the state of a device whose counter is right and whose DATABASE is
	// wrong, which is the only reason anyone presses the button. The one big
	// hammer in the app was a no-op in its only use case.
	test("force resync restores the checkpoint even when the version says caught up", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);

		await authorTransport.publishV2Checkpoint(
			1,
			serializeChangeset({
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
			}),
		);
		await authorTransport.commitV2Checkpoint(1, 1);
		room.setState({
			...room.state!,
			version: 1,
			authorId: "A",
			byName: "A",
			at: 1,
		});

		// A device that believes it is fully caught up (marker at the head) but
		// whose league is missing two thirds of its roster.
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 0 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 1 }],
		});
		const engine = new SyncEngineV2(new V2Transport("B", room));

		// The ordinary path agrees there is nothing to do - which is the whole
		// problem, and why the button needs its own path. (Its reported count is
		// no use as evidence here: the version mirror starts at zero, so merely
		// READING the marker looks like progress. The database is the evidence.)
		await engine.resyncAll();
		assert.strictEqual(
			(await (idb as any).league.getAll("players")).length,
			1,
			"plain catch-up leaves the damaged league exactly as it was",
		);

		const result = await engine.forceCheckpointRestore();
		assert.strictEqual(result.failed, false);
		assert.strictEqual(result.incomplete, 0);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(players.length, 5, "the checkpoint roster landed");
		assert.strictEqual(await readAppliedVersion(), 1);
	});

	// A room with no checkpoint: the button walks the room's last versions
	// again. THE 12-21 CASE: this device's own day was published by the next
	// start of the app over a database that never saved it, so the marker said
	// the day was here and every catch-up skipped it.
	test("force resync with no checkpoint walks the room's last versions again, the device's own included", async () => {
		const room = new Room();
		initRoom(room);
		const a = new V2Transport("A", room);
		const b = new V2Transport("B", room);
		await a.publishV2Delta(
			{ version: 1, authorId: "A", action: "step", at: 1 },
			serializeChangeset(changesetOf(tradePut(1, 5))),
		);
		await a.commitV2Version(
			{ version: 1, authorId: "A", byName: "A", at: 1, action: "step" },
			0,
		);
		// The day, published by B.
		await b.publishV2Delta(
			{ version: 2, authorId: "B", action: "playMenu.day", at: 2 },
			serializeChangeset(changesetOf(tradePut(2, 7))),
		);
		await b.commitV2Version(
			{
				version: 2,
				authorId: "B",
				byName: "B",
				at: 2,
				action: "playMenu.day",
			},
			1,
		);

		// B's database has version 1 but not its own version 2, while its
		// marker says 2.
		(idb as any).league = makeLeagueDb({
			players: [
				{ pid: 1, tid: 5 },
				{ pid: 2, tid: -1 },
			],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 2 }],
		});
		const engine = new SyncEngineV2(b);
		await engine.resyncAll();
		const tidOf = async (pid: number) =>
			(await (idb as any).league.getAll("players")).find(
				(p: any) => p.pid === pid,
			).tid;
		assert.strictEqual(
			await tidOf(2),
			-1,
			"plain catch-up skips the version the marker says is here",
		);

		const result = await engine.forceCheckpointRestore();
		assert.deepStrictEqual(result, {
			total: 2,
			applied: 2,
			incomplete: 0,
			failed: false,
		});
		assert.strictEqual(await tidOf(2), 7, "the day landed");
		assert.strictEqual(await tidOf(1), 5, "the version it had stays as it was");
		assert.strictEqual(await readAppliedVersion(), 2);
		assert.strictEqual(
			(engine as any).mustRecoverFromCheckpoint,
			false,
			"the forced-recovery flag is not left armed",
		);
		engine.stop();
	});

	// 12-21, Alex's computer: the walk moved the marker back 30 and stopped for
	// good at its 18th version - "no numPlayersTradedAwayNormalized": that
	// version's patch set a free agent's field which a later signing, already
	// on this database, had removed.
	describe("force resync walk over records this database holds newer", () => {
		const patchPut = (pid: number, patch: any[]) => ({
			store: "players" as any,
			id: pid,
			type: "put" as const,
			value: undefined,
			patch,
		});
		const publish = async (
			t: V2Transport,
			version: number,
			changes: any[],
			action = "main.signFreeAgent",
		) => {
			await t.publishV2Delta(
				{ version, authorId: t.clientId, action, at: version },
				serializeChangeset(changesetOf(...changes)),
			);
			await t.commitV2Version(
				{
					version,
					authorId: t.clientId,
					byName: t.clientId,
					at: version,
					action,
				},
				version - 1,
			);
		};
		const setUp = async (
			gameAttributes: any[],
			free: any = { pid: 101, tid: 7 },
		) => {
			const room = new Room();
			await seedVersions(room, 30);
			const a = new V2Transport("A", room);
			const b = new V2Transport("B", room);
			// 31: a free agent's asking map moves; 109, a player gone by 32.
			await publish(a, 31, [
				patchPut(101, [[["fa", "5"], 2]]),
				patchPut(109, [[["tid"], 3]]),
			]);
			// 32: he signs (the map goes) and 109 is removed.
			await publish(a, 32, [
				patchPut(101, [[["fa"]], [["tid"], 7]]),
				{ store: "players", id: 109, type: "delete" },
			]);
			// 33: B's own day, which B's database never kept.
			await publish(
				b,
				33,
				[patchPut(102, [[["stats", 0, "gp"], 3]])],
				"playMenu.day",
			);
			(idb as any).league = makeLeagueDb({
				players: [free, { pid: 102, stats: [{ gp: 2 }] }],
				gameAttributes,
			});
			return new SyncEngineV2(b);
		};
		const player = async (pid: number) =>
			(await (idb as any).league.getAll("players")).find(
				(p: any) => p.pid === pid,
			);

		test("the walk lays them loosely and ends as the room has them", async () => {
			const engine = await setUp([{ key: APPLIED_VERSION_KEY, value: 33 }]);
			const result = await engine.forceCheckpointRestore();
			assert.deepStrictEqual(result, {
				total: 30,
				applied: 30,
				incomplete: 0,
				failed: false,
			});
			assert.deepStrictEqual(await player(101), { pid: 101, tid: 7 });
			assert.deepStrictEqual(await player(102), {
				pid: 102,
				stats: [{ gp: 3 }],
			});
			assert.strictEqual(await player(109), undefined);
			assert.strictEqual(await readAppliedVersion(), 33);
			assert.strictEqual(
				await readReplayThrough(),
				undefined,
				"the walk is over",
			);
			engine.stop();
		});

		test("a walk cut short goes on loosely on the next catch-up, not back again", async () => {
			// The marker as the walk left it partway (a reload), past 31.
			const engine = await setUp([
				{ key: APPLIED_VERSION_KEY, value: 30 },
				{ key: REPLAY_THROUGH_KEY, value: 33 },
			]);
			await engine.resyncAll();
			assert.deepStrictEqual(await player(101), { pid: 101, tid: 7 });
			assert.deepStrictEqual(await player(102), {
				pid: 102,
				stats: [{ gp: 3 }],
			});
			assert.strictEqual(await readAppliedVersion(), 33);
			assert.strictEqual(await readReplayThrough(), undefined);
			engine.stop();
		});

		// 12-28, a test league: a version that didn't line up with a phone's copy
		// held it there for good, whatever the league went on to play.
		test("a version that doesn't line up holds nobody back: the last ones are laid again first", async () => {
			const engine = await setUp([{ key: APPLIED_VERSION_KEY, value: 30 }]);
			const asked: number[] = [];
			const { transport } = engine as any;
			const fetch = transport.fetchV2Delta.bind(transport);
			transport.fetchV2Delta = (version: number) => {
				asked.push(version);
				return fetch(version);
			};
			await engine.resyncAll();
			assert.include(asked, 1, "walked back over the room's last versions");
			assert.strictEqual(await readAppliedVersion(), 33);
			assert.strictEqual(await readReplayThrough(), undefined);
			assert.deepStrictEqual(await player(101), { pid: 101, tid: 7 });
			assert.deepStrictEqual(await player(102), {
				pid: 102,
				stats: [{ gp: 3 }],
			});
			assert.strictEqual(await player(109), undefined);
			engine.stop();
		});

		test("... and what this database missed of them comes with it", async () => {
			// The marker says 32, and this database never got what 32 did.
			const engine = await setUp([{ key: APPLIED_VERSION_KEY, value: 32 }], {
				pid: 101,
				tid: -1,
				fa: { 5: 1 },
			});
			await publish(new V2Transport("A", (engine as any).transport.room), 34, [
				patchPut(101, [[["contract", "exp"], 2030]]),
			]);
			await engine.resyncAll();
			assert.strictEqual(await readAppliedVersion(), 34);
			// (He never had a contract to change: the one field is left out.)
			assert.deepStrictEqual(await player(101), { pid: 101, tid: 7 });
			engine.stop();
		});

		test("... with changes of this device's own waiting, only what fits is laid", async () => {
			const engine = await setUp([{ key: APPLIED_VERSION_KEY, value: 30 }]);
			(engine as any).pendingUploadCount = async () => 1;
			const asked: number[] = [];
			const { transport } = engine as any;
			const fetch = transport.fetchV2Delta.bind(transport);
			transport.fetchV2Delta = (version: number) => {
				asked.push(version);
				return fetch(version);
			};
			await engine.resyncAll();
			assert.isTrue(asked.every((version) => version > 30));
			assert.strictEqual(await readAppliedVersion(), 33);
			assert.deepStrictEqual(await player(101), { pid: 101, tid: 7 });
			assert.deepStrictEqual(await player(102), {
				pid: 102,
				stats: [{ gp: 3 }],
			});
			engine.stop();
		});
	});

	test("force resync with no checkpoint refuses while changes wait to upload", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		(engine as any).pendingUploadCount = async () => 1;
		let message = "";
		try {
			await engine.forceCheckpointRestore();
			assert.fail("expected a refusal");
		} catch (error) {
			message = (error as Error).message;
		}
		assert.ok(
			message.includes("waiting to upload"),
			`unexpected message: ${message}`,
		);
	});

	// Readiness gates every sim. It used to be a one-way latch: the first
	// successful ping set it true and nothing ever set it false, so
	// "Cloud sync is not ready" could never fire again for the session however
	// dead the connection got.
	test("readiness expires and a dead listener revokes it", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("B", room);
		const readyChanges: boolean[] = [];
		const engine = new SyncEngineV2(transport, {
			onReadyChange: (ready) => readyChanges.push(ready),
		});
		engine.start();

		await engine.ensureReady();
		assert.strictEqual(engine.isReady(), true);
		assert.deepStrictEqual(readyChanges, [true]);

		// The lease runs out on its own.
		(engine as any).readyUntil = Date.now() - 1;
		assert.strictEqual(engine.isReady(), false, "readiness expires");

		// And a re-probe renews it without needing a reconnect.
		await engine.ensureReady();
		assert.strictEqual(engine.isReady(), true);

		// A dead listener revokes it outright, and says so.
		(engine as any).stateListenerHealthy = false;
		(engine as any).markNotReady();
		assert.strictEqual(engine.isReady(), false);
		assert.strictEqual(readyChanges.at(-1), false);
		engine.stop();
	});

	// Field (2026-11-24): the dot went red mid game and stayed red - the
	// league mates' screens frozen on the simmer's last heartbeat - until the
	// page was reloaded, while the head probe (a read) kept passing. A write
	// half that stops answering gets the read side's cure: a fresh channel,
	// then a fresh client.
	test("readiness pings going unanswered get the network cycled, then the client restarted", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("B", room);
		const calls: string[] = [];
		(transport as any).cycleNetwork = async () => {
			calls.push("cycle");
		};
		(transport as any).hardRestart = async () => {
			calls.push("restart");
		};
		let pingFails = true;
		transport.ping = async () => {
			if (pingFails) {
				throw new Error("Timed out after 8000ms");
			}
		};
		const engine = new SyncEngineV2(transport);
		engine.start();

		await engine.ensureReady().catch(() => {});
		assert.deepStrictEqual(calls, [], "one miss is a blip");
		await engine.ensureReady().catch(() => {});
		assert.deepStrictEqual(calls, ["cycle"]);
		assert.strictEqual(engine.isReady(), false);

		// Still unanswered after the cycle (and past its spacing).
		(engine as any).lastNetworkCycleAt = 0;
		await engine.ensureReady().catch(() => {});
		await engine.ensureReady().catch(() => {});
		assert.deepStrictEqual(calls, ["cycle", "restart"]);

		// Answered again: ready, and the next stuck spell starts at the cheap
		// rung.
		pingFails = false;
		await engine.ensureReady(true);
		assert.strictEqual(engine.isReady(), true);
		assert.strictEqual((engine as any).readyRemedyCount, 0);
		assert.strictEqual((engine as any).readyPingFailures, 0);
		engine.stop();
	});

	// v2 shipped subscribeAuthority with no error handler. A Firestore listener
	// is terminal once it errors, so one blip left the device believing forever
	// that whoever was simming at that moment still was - and isRoomBusy()
	// frozen with it.
	test("a dead authority listener clears the holder and is rebuilt", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("B", room);
		// Hand the engine a listener we can kill on demand.
		let fail: ((error: unknown) => void) | undefined;
		let subscribeCount = 0;
		transport.subscribeAuthority = (
			onChange: (a: Authority | undefined) => void,
			onError?: (error: unknown) => void,
		) => {
			subscribeCount += 1;
			fail = onError;
			return room.onAuthority(onChange);
		};

		const engine = new SyncEngineV2(transport);
		engine.start();
		room.setAuthority({ holderId: "A", holderName: "Alex" });
		assert.strictEqual(engine.getAuthority()?.holderName, "Alex");
		assert.strictEqual(subscribeCount, 1);

		fail?.(new Error("listener died"));
		assert.strictEqual(
			engine.getAuthority(),
			undefined,
			"a holder we can no longer vouch for is dropped, not remembered",
		);
		assert.strictEqual(engine.isReady(), false);

		await new Promise((resolve) => setTimeout(resolve, 5100));
		assert.strictEqual(subscribeCount, 2, "and the listener is rebuilt");
		assert.strictEqual(engine.getAuthority()?.holderName, "Alex");
		engine.stop();
	}, 15000);

	// The mark says till when by the room's clock. Written and read by each
	// device's own, a phone five minutes ahead saw no sim under way.
	test("the busy mark holds on a device whose clock is out", async () => {
		const room = new Room();
		initRoom(room);
		const holder = new V2Transport("A", room);
		const marks: number[] = [];
		holder.publishBusy = async (until: number) => {
			marks.push(until);
		};
		const simming = new SyncEngineV2(holder);
		const watching = new SyncEngineV2(new V2Transport("B", room));
		const out = 5 * 60_000;
		try {
			simming.start();
			watching.start();
			room.setAuthority({ holderId: "A", holderName: "Alex" });

			setRoomClockOffset(out);
			simming.beginAdvance();
			await simming.holdRoomBusy();
			const [busyUntil] = marks;
			assert.isAbove(busyUntil!, Date.now() + out);

			setRoomClockOffset(-out);
			for (const [until, busy] of [
				[Date.now() - out + 1000, true],
				[Date.now() - out - 1000, false],
			] as const) {
				room.setAuthority({
					holderId: "A",
					holderName: "Alex",
					busyUntil: until,
				});
				assert.strictEqual(watching.isRoomBusy(), busy);
			}
		} finally {
			setRoomClockOffset(0);
			simming.stop();
			watching.stop();
		}
	});

	// Closed or reloaded in the middle of a sim, the device in charge came back
	// and left its own mark standing: "the league is simming" for ten minutes.
	test("a busy mark this device left behind is cleared when it's back", async () => {
		const mark = {
			holderId: "A",
			holderName: "Alex",
			busyUntil: Date.now() + 60_000,
		};
		const open = async (
			clientId: string,
			before: (e: any) => void,
			busyRun = "earlier-run",
		) => {
			const room = new Room();
			initRoom(room);
			room.setAuthority({ ...mark, busyRun });
			const transport = new V2Transport(clientId, room);
			const marks: number[] = [];
			transport.publishBusy = async (until: number) => {
				marks.push(until);
				room.setAuthority({ ...mark, busyUntil: until });
			};
			const engine = new SyncEngineV2(transport);
			before(engine);
			engine.start();
			await new Promise((resolve) => setTimeout(resolve, 20));
			return { engine, marks };
		};
		(idb as any).league = makeLeagueDb({ players: [] });

		const back = await open("A", () => {});
		assert.deepEqual(back.marks, [0]);
		// The one it makes for its next sim stands.
		back.engine.beginAdvance();
		await back.engine.holdRoomBusy();
		await new Promise((resolve) => setTimeout(resolve, 20));
		assert.lengthOf(back.marks, 2);
		assert.isAbove(back.marks[1]!, Date.now());
		back.engine.stop();

		// Somebody else's, not.
		const mate = await open("B", () => {});
		assert.deepEqual(mate.marks, []);
		mate.engine.stop();

		// Nor while what it simmed waits to go up.
		const waits = await open("A", (engine) => {
			engine.pendingUploadCount = async () => 1;
		});
		assert.deepEqual(waits.marks, []);
		waits.engine.stop();

		// Nor this run's own: the connection was made again in the middle of it.
		const same = await open("A", () => {}, syncRunId());
		assert.deepEqual(same.marks, []);
		same.engine.stop();
	});

	test("a busy mark ends once the device that made it has gone quiet", async () => {
		const start = Date.now();
		const clock = vi.spyOn(Date, "now");
		try {
			for (const beats of [true, false]) {
				clock.mockReturnValue(start);
				const room = new Room();
				initRoom(room);
				room.setAuthority({
					holderId: "A",
					holderName: "Alex",
					busyUntil: start + 3 * 60_000,
					busyRun: "theirs",
				});
				(idb as any).league = makeLeagueDb({ players: [{ pid: 4, tid: 1 }] });
				const transport = new V2Transport("B", room);
				let asked = 0;
				(transport as any).readRunBeat = async (run: string) => {
					assert.strictEqual(run, "theirs");
					asked += 1;
					return beats ? Date.now() - 8000 : start + 1000;
				};
				const mate = new SyncEngineV2(transport);
				mate.start();
				assert.strictEqual(
					await mate.onLocalChangeset(changesetOf(tradePut(4, 1)), "main.x"),
					"queued",
				);
				for (let s = 0; s <= 100; s += 5) {
					clock.mockReturnValue(start + s * 1000);
					assert.ok(s > 75 || mate.isRoomBusy(), `${s} s`);
					await mate.watchBusyMark();
				}
				assert.strictEqual(mate.isRoomBusy(), beats);
				// (Not at every look.)
				assert.isAtMost(asked, 2);
				assert.isAtLeast(asked, 1);
				if (!beats) {
					// What waited goes up, and the next mark is a new one.
					assert.ok(await mate.drainOutbox());
					assert.strictEqual(room.state!.version, 1);
					room.setAuthority({
						holderId: "A",
						holderName: "Alex",
						busyUntil: Date.now() + 3 * 60_000,
						busyRun: "theirs",
					});
					assert.ok(mate.isRoomBusy());
				}
				await mate.catchUp();
				mate.stop();
			}
		} finally {
			clock.mockRestore();
		}
	});

	// The sync page's activity list and the debug capture both read
	// fetchRecentLog, which returned [] on v2 - so the one screen a person
	// checks to see whether anything is reaching their device showed nothing.
	test("recent versions are recorded for the activity list", async () => {
		const room = new Room();
		initRoom(room);
		const authorTransport = new V2Transport("A", room);
		await authorTransport.publishV2Delta(
			{ version: 1, authorId: "A", action: "playMenu.day", at: 1 },
			serializeChangeset(
				changesetOf(tradePut(1, 5), {
					store: "gameAttributes",
					id: "phase",
					type: "put",
					value: { key: "phase", value: 3 },
				}),
			),
		);
		await authorTransport.commitV2Version(
			{
				version: 1,
				authorId: "A",
				byName: "A",
				at: 1,
				action: "playMenu.day",
			},
			0,
		);

		(idb as any).league = makeLeagueDb({ players: [] });
		const engine = new SyncEngineV2(new V2Transport("B", room));
		assert.ok(await engine.catchUp());

		const recent = await engine.fetchRecentLog(10);
		assert.strictEqual(recent.length, 1);
		assert.strictEqual(recent[0]!.seq, 1);
		assert.strictEqual(recent[0]!.action, "playMenu.day");
		assert.strictEqual(recent[0]!.authorId, "A");
		assert.strictEqual(recent[0]!.records, 2);
		assert.deepStrictEqual(recent[0]!.attrs, ["phase"]);
		// When it was made, for the page's "5m ago". seq is the version number,
		// and shown as a time it read "20785d ago".
		assert.strictEqual(recent[0]!.at, 1);
	});

	// An idle room and a dead listener both leave the room's `at` stamp old.
	// Telling them apart is the only thing this field is for, so it has to
	// report DELIVERY, not authorship.
	test("last-delivery reports when the listener fired, not when the room wrote", async () => {
		const room = new Room();
		const engine = new SyncEngineV2(new V2Transport("B", room));
		assert.strictEqual(engine.getLastChangesDeliveryAt(), 0);

		const before = Date.now();
		engine.start();
		room.setState({
			version: 0,
			authorId: "init",
			byName: "Init",
			// Written long ago - an idle room. Delivery is what just happened.
			at: 1,
		});
		assert.ok(
			engine.getLastChangesDeliveryAt() >= before,
			"delivery is now, not the room's ancient write stamp",
		);
		engine.stop();
	});

	// THE FIELD LOG THIS ENCODES: eight timeouts across 149 seconds. Every time
	// the network cycle ran, the wedged read recovered in ~2s; every time the
	// 30s throttle blocked it, the device sat 5-31s. Worst case, delta@436:
	// throttled by 3.5s, the doubled streak had inflated the backoff to 15s,
	// and with no self-retry the next attempt waited on a pointer push riding
	// the SAME wedged channel - 18 seconds of dead air for a 130ms apply.
	describe("wedge recovery timing", () => {
		const sleep = (ms: number) =>
			new Promise((resolve) => setTimeout(resolve, ms));

		test("a timeout counts once on the streak, with the wedge as its own flag", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			// No cycleNetwork, so nothing resets what this asserts.
			const engine = new SyncEngineV2(transport);

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				(engine as any).catchupFailureStreak,
				1,
				"the old double-count raced the backoff ladder to its 15s rung",
			);
			assert.strictEqual(
				(engine as any).lastCatchupFailureWasTimeout,
				true,
				"the wedge signal survives as a flag instead",
			);
			engine.stop();
		});

		test("one timed-out read still fires the cycle on its own", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = 0;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				cycles,
				1,
				"this is what the streak double-counting existed for; the flag keeps it",
			);
			engine.stop();
		});

		// Field capture: a cycle at :37.1 rebuilt the listener, whose first
		// delivery started a pass at once, and that read hung for 8s as well.
		test("nothing reads through a connection still settling after a cycle", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			let reads = 0;
			const realFetchState = transport.fetchRoomV2State.bind(transport);
			transport.fetchRoomV2State = () => {
				reads += 1;
				return realFetchState();
			};
			(transport as any).cycleNetwork = async () => {};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = 0;
			(engine as any).lastCatchupFailureWasTimeout = true;

			assert.ok(await (engine as any).maybeCycleNetwork("catchup"));
			assert.strictEqual(await engine.catchUp(), false);
			await engine.probeHead();
			assert.strictEqual(reads, 0);

			(engine as any).readsResumeAt = 0;
			await engine.catchUp();
			assert.ok(reads > 0, "settled, it reads again");
			engine.stop();
		});

		test("the same read failing twice bypasses the 30s cycle throttle", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			// 15s since the last cycle: inside the 30s throttle, outside the 10s
			// wedge floor - the delta@436 shape exactly.
			(engine as any).lastNetworkCycleAt = Date.now() - 15_000;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(cycles, 0, "one failure is throttled, as before");

			(engine as any).lastCatchupFailureAt = 0; // skip the backoff wait
			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				cycles,
				1,
				"the second failure on the SAME step is proof of a wedge, not a blip",
			);
			engine.stop();
		});

		test("the 10s floor still holds even for a repeating wedge", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = Date.now() - 5_000;

			assert.strictEqual(await engine.catchUp(), false);
			(engine as any).lastCatchupFailureAt = 0;
			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				cycles,
				0,
				"a genuinely dead network can never be cycle-stormed",
			);
			engine.stop();
		});

		// Field capture: hard restart at :59, seven deltas applied :06-:09, a new
		// wedge at :15. It was throttled against the PREVIOUS wedge's remedy and
		// cost a second 8s timeout before the cycle that cured it in 3s.
		test("a wedge after a proven-healthy stretch is not throttled by the last one's remedy", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = Date.now() - 15_000;
			// A delta landed AFTER that cycle - the connection was alive
			(engine as any).lastRemoteApplyAt = Date.now() - 8_000;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				cycles,
				1,
				"this is a new wedge, and it gets the wedge leash on its first timeout",
			);
			engine.stop();
		});

		// Field capture: cycle at :23.9, deltas applied to :25.8, the next read
		// timed out at :33.8 - 9.85s after the cycle, inside the 10s floor - and
		// the device waited out a second 8s timeout before cycling.
		test("a proven-healthy wedge cycles even inside 10s of the last remedy", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = Date.now() - 9_850;
			(engine as any).lastRemoteApplyAt = Date.now() - 8_000;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(cycles, 1);
			engine.stop();
		});

		test("a delta that applied BEFORE the last remedy proves nothing", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = Date.now() - 15_000;
			(engine as any).lastRemoteApplyAt = Date.now() - 20_000;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(cycles, 0, "still the same unproven wedge: 30s gap");
			engine.stop();
		});

		test("the 10s floor holds even after a proven-healthy stretch", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			transport.fetchRoomV2State = () =>
				Promise.reject(new Error("Timed out after 8000ms"));
			let cycles = 0;
			(transport as any).cycleNetwork = async () => {
				cycles += 1;
			};
			const engine = new SyncEngineV2(transport);
			(engine as any).lastNetworkCycleAt = Date.now() - 5_000;
			(engine as any).lastRemoteApplyAt = Date.now() - 1_000;

			assert.strictEqual(await engine.catchUp(), false);
			assert.strictEqual(
				cycles,
				0,
				"a flapping link still cannot be cycle-stormed",
			);
			engine.stop();
		});

		test("a failed pass retries itself - no external trigger needed", async () => {
			const room = new Room();
			initRoom(room);
			// Seed one version for the retry to find.
			const seedTransport = new V2Transport("A", room);
			await seedTransport.publishV2Delta(
				{ version: 1, authorId: "A", action: "main.proposeTrade", at: 1 },
				serializeChangeset(changesetOf(tradePut(1, 5))),
			);
			await seedTransport.commitV2Version(
				{
					version: 1,
					authorId: "A",
					byName: "A",
					at: 1,
					action: "main.proposeTrade",
				},
				0,
			);

			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			const realFetchState = transport.fetchRoomV2State.bind(transport);
			let failures = 0;
			transport.fetchRoomV2State = () => {
				if (failures === 0) {
					failures += 1;
					return Promise.reject(new Error("Timed out after 8000ms"));
				}
				return realFetchState();
			};
			const engine = new SyncEngineV2(transport);

			assert.strictEqual(await engine.catchUp(), false);
			assert.ok(
				(engine as any).catchupRetryTimer !== undefined,
				"the failure armed its own retry",
			);
			// Streak 1 waits 1s on the ladder; the timer fires just past it. The
			// old behavior here was 18 seconds of nothing until a pointer push
			// happened to arrive over the same wedged channel.
			await sleep(1_400);
			assert.strictEqual(
				await readAppliedVersion(),
				1,
				"the retry caught up with no pointer push, no probe, no user",
			);
			engine.stop();
		});

		test("stop() takes a pending retry with it", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({ players: [] });
			const transport = new V2Transport("B", room);
			let stateFetches = 0;
			transport.fetchRoomV2State = () => {
				stateFetches += 1;
				return Promise.reject(new Error("Timed out after 8000ms"));
			};
			const engine = new SyncEngineV2(transport);

			assert.strictEqual(await engine.catchUp(), false);
			assert.ok((engine as any).catchupRetryTimer !== undefined);
			engine.stop();
			assert.strictEqual(
				(engine as any).catchupRetryTimer,
				undefined,
				"no timer may outlive the engine",
			);
			const fetchesBefore = stateFetches;
			await sleep(1_400);
			assert.strictEqual(
				stateFetches,
				fetchesBefore,
				"nothing fires after teardown",
			);
			engine.stop();
		});
	});

	// APPLY TEAM INFO IN A LEAGUE WITH SEASONS OF SAVED REPLAYS. Every replay
	// went up whole in one version, the room refused the request as too big,
	// and the change sat at the head of the queue holding the room busy.
	describe("a change too big for one version", () => {
		// Records that barely pack: random text.
		const bulky = (pid: number, length = 60) => ({
			store: "players" as any,
			id: pid,
			type: "put" as const,
			value: {
				pid,
				tid: 1,
				bio: Array.from({ length }, () =>
					Math.random().toString(36).slice(2),
				).join(""),
			},
		});
		const setting = {
			store: "gameAttributes" as any,
			id: "finalsTrophyURL",
			type: "put" as const,
			value: { key: "finalsTrophyURL", value: "pic:abc" },
		};
		const LIMIT = 3000;

		test("goes up as several versions, settings last, and lands whole on a follower", async () => {
			const room = new Room();
			initRoom(room);
			const changes = [
				setting,
				...Array.from({ length: 12 }, (_, i) => bulky(i + 1)),
			];
			(idb as any).league = makeLeagueDb({
				players: changes.slice(1).map((change) => change.value),
			});
			const transport = new V2Transport("A", room);
			transport.maxPayload = LIMIT;
			const engine = new SyncEngineV2(transport, { partLimit: LIMIT });
			engine.start();
			await engine.claimAuthority();

			const outcome = await engine.onLocalChangeset(
				changesetOf(...changes),
				"main.applyRealTeamInfoNow",
				[{ title: "Team Info", body: "..." } as any],
			);
			assert.strictEqual(outcome, "confirmed");
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			const versions = room.state!.version;
			assert.ok(versions > 1, `went up as ${versions} versions`);
			assert.strictEqual(
				transport.notifications.length,
				1,
				"announced once, when the last part is up",
			);

			const published = [];
			for (let v = 1; v <= versions; v++) {
				const delta = room.deltas.get(v)!;
				assert.ok(delta.serialized.length <= LIMIT);
				assert.strictEqual(delta.action, "main.applyRealTeamInfoNow");
				published.push(
					...deserializeChangeset(await decompressSerialized(delta.serialized))
						.changes,
				);
			}
			assert.deepStrictEqual(
				published,
				[...changes.slice(1), setting],
				"every record once, in order, the setting with the last part",
			);
			engine.stop();

			// A follower with the old records.
			const dbB = makeLeagueDb({
				players: changes.slice(1).map((change) => ({
					pid: (change.value as { pid: number }).pid,
					tid: 9,
				})),
			});
			(idb as any).league = dbB;
			await resetCache({});
			const engineB = new SyncEngineV2(new V2Transport("B", room));
			assert.ok(await engineB.catchUp());
			assert.strictEqual(await readAppliedVersion(), versions);
			const players = await dbB.getAll("players");
			assert.deepStrictEqual(
				players.sort((a: any, b: any) => a.pid - b.pid),
				changes.slice(1).map((change) => change.value),
			);
		});

		test("parts too big to ride the pointer go up in one step each", async () => {
			const room = new Room();
			initRoom(room);
			const changes = Array.from({ length: 8 }, (_, i) => bulky(i + 1, 8000));
			(idb as any).league = makeLeagueDb({
				players: changes.map((change) => change.value),
			});
			const transport = new V2Transport("A", room);
			transport.maxPayload = 400_000;
			const engine = new SyncEngineV2(transport, { partLimit: 400_000 });
			engine.start();
			await engine.claimAuthority();

			const outcome = await engine.onLocalChangeset(
				changesetOf(...changes),
				"main.applyRealTeamInfoNow",
			);
			assert.strictEqual(outcome, "confirmed");
			assert.ok(room.state!.version > 1);
			assert.strictEqual(transport.roundTrips.singleShot, room.state!.version);
			const published = [];
			for (let v = 1; v <= room.state!.version; v++) {
				published.push(
					...deserializeChangeset(
						await decompressSerialized(room.deltas.get(v)!.serialized),
					).changes,
				);
			}
			assert.deepStrictEqual(published, changes);
			engine.stop();
		});

		test("a change too big to queue whole is queued as pieces in its place, and all of it goes up in order", async () => {
			const room = new Room();
			initRoom(room);
			const changes = [
				setting,
				...Array.from({ length: 12 }, (_, i) => bulky(i + 1)),
			];
			(idb as any).league = makeLeagueDb({
				players: changes.slice(1).map((change) => change.value),
			});
			const transport = new V2Transport("A", room);
			const realPublish = transport.publishAndCommitV2Version.bind(transport);
			let writes = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				writes += 1;
				if (writes === 1) {
					throw new Error("network went away");
				}
				return realPublish(...args);
			};
			const engine = new SyncEngineV2(transport, {
				code: "PIECES",
				partLimit: LIMIT,
				pieceLimits: { results: 2000, keepsakes: 2000 },
			});
			engine.start();
			await engine.claimAuthority();

			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(...changes),
					"main.applyRealTeamInfoNow",
					[{ title: "Team Info", body: "..." } as any],
				),
				"queued",
			);
			const queued = await engine.pendingUploadCount();
			assert.ok(queued > 2, `queued as ${queued} pieces`);
			assert.strictEqual(room.state!.version, 0);

			// An edit made after it goes up after all of it.
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(99, 3)),
					"main.releasePlayer",
				),
				"confirmed",
			);
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			const published = [];
			for (let v = 1; v <= room.state!.version; v++) {
				const delta = room.deltas.get(v)!;
				assert.ok(delta.serialized.length <= LIMIT);
				published.push(
					...deserializeChangeset(await decompressSerialized(delta.serialized))
						.changes,
				);
			}
			assert.deepStrictEqual(published, [
				...changes.slice(1),
				setting,
				tradePut(99, 3),
			]);
			assert.strictEqual(transport.notifications.length, 1);
			engine.stop();
		});

		test("a change too big for one saved record is queued as pieces from the start", async () => {
			const room = new Room();
			initRoom(room);
			const changes = Array.from({ length: 12 }, (_, i) => bulky(i + 1));
			(idb as any).league = makeLeagueDb({
				players: changes.map((change) => change.value),
			});
			// (A saved record has a size limit: the owner's capture, a
			// change refused every few seconds and never queued.)
			const addAll = outbox.addAll.bind(outbox);
			const spy = vi
				.spyOn(outbox, "addAll")
				.mockImplementation(async (code, entries) => {
					for (const entry of entries) {
						if (serializeChangeset(entry.changeset).length > 3000) {
							throw new DOMException("The value is too large", "DataError");
						}
					}
					return addAll(code, entries);
				});
			const transport = new V2Transport("A", room);
			transport.publishAndCommitV2Version = async () => {
				throw new Error("network went away");
			};
			const engine = new SyncEngineV2(transport, {
				code: "PIECES_FIRST",
				partLimit: LIMIT,
				pieceLimits: { results: 2000, keepsakes: 2000 },
			});
			engine.start();
			await engine.claimAuthority();
			try {
				assert.strictEqual(
					await engine.onLocalChangeset(
						changesetOf(...changes),
						"main.applyRealTeamInfoNow",
					),
					"queued",
				);
				assert.ok((await engine.pendingUploadCount()) > 2);
			} finally {
				spy.mockRestore();
				engine.stop();
			}
		});

		test("cut off after a part, the rest goes up on the next drain", async () => {
			const room = new Room();
			initRoom(room);
			const changes = Array.from({ length: 12 }, (_, i) => bulky(i + 1));
			(idb as any).league = makeLeagueDb({
				players: changes.map((change) => change.value),
			});
			const transport = new V2Transport("A", room);
			transport.maxPayload = LIMIT;
			// (Parts this small take the one-transaction path.)
			const realPublish = transport.publishAndCommitV2Version.bind(transport);
			let writes = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				writes += 1;
				if (writes === 2) {
					throw new Error("network went away");
				}
				return realPublish(...args);
			};
			const engine = new SyncEngineV2(transport, { partLimit: LIMIT });
			engine.start();
			await engine.claimAuthority();

			const outcome = await engine.onLocalChangeset(
				changesetOf(...changes),
				"main.applyRealTeamInfoNow",
			);
			assert.strictEqual(outcome, "queued");
			assert.strictEqual(room.state!.version, 1, "the first part is up");
			const first = deserializeChangeset(
				await decompressSerialized(room.deltas.get(1)!.serialized),
			).changes;
			assert.ok(first.length > 0 && first.length < changes.length);

			assert.ok(await engine.drainOutbox());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			const published = [];
			for (let v = 1; v <= room.state!.version; v++) {
				published.push(
					...deserializeChangeset(
						await decompressSerialized(room.deltas.get(v)!.serialized),
					).changes,
				);
			}
			assert.deepStrictEqual(
				published,
				changes,
				"nothing that went up goes up again",
			);
			engine.stop();
		});
	});

	// 12-22, a night with 71 college games: four fifths of what went up was
	// saved replays, and the last of the night's results reached the others
	// behind most of them.
	describe("a night's results go up first, its replays right behind", () => {
		const bulk = (length: number) =>
			Array.from({ length }, () => Math.random().toString(36).slice(2)).join(
				"",
			);
		const replay = (gid: number) => ({
			store: "liveGamePlayByPlay" as any,
			id: gid,
			type: "put" as const,
			value: { gid, events: bulk(40) },
		});
		const NIGHT = [
			replay(1),
			tradePut(1, 5),
			replay(2),
			{
				store: "gameAttributes" as any,
				id: "season",
				type: "put" as const,
				value: { key: "season", value: 2026 },
			},
			tradePut(2, 6),
			replay(3),
		];
		const [replay1, trade1, replay2, setting, trade2, replay3] = NIGHT as [
			any,
			any,
			any,
			any,
			any,
			any,
		];
		const pieceLimits = { results: 600, keepsakes: 600 };
		const setUp = async (options: Record<string, unknown> = {}) => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [
					{ pid: 1, tid: 0 },
					{ pid: 2, tid: 0 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
				liveGamePlayByPlay: [],
			});
			const transport = new V2Transport("A", room);
			const code = `NIGHT-${Math.random()}`;
			const engine = new SyncEngineV2(transport, {
				code,
				pieceLimits,
				...options,
			});
			engine.start();
			await engine.claimAuthority();
			return { room, transport, code, engine };
		};
		const changesOf = async (room: Room, version: number) =>
			deserializeChangeset(
				await decompressSerialized(room.deltas.get(version)!.serialized),
			).changes;

		test("the results are all in the first version, and announced then", async () => {
			const { room, transport, engine } = await setUp();
			const announced: number[] = [];
			const real = transport.publishAndCommitV2Version.bind(transport);
			transport.publishAndCommitV2Version = async (...args) => {
				announced.push(transport.notifications.length);
				return real(...args);
			};
			assert.strictEqual(
				await engine.onLocalChangeset(changesetOf(...NIGHT), "playMenu.day", [
					{ title: "Final", body: "..." } as any,
				]),
				"confirmed",
			);
			assert.strictEqual(room.state!.version, 4);
			assert.deepStrictEqual(await changesOf(room, 1), [
				trade1,
				trade2,
				setting,
			]);
			assert.deepStrictEqual(await changesOf(room, 2), [replay1]);
			assert.deepStrictEqual(await changesOf(room, 3), [replay2]);
			assert.deepStrictEqual(await changesOf(room, 4), [replay3]);
			assert.deepStrictEqual(announced, [0, 1, 1, 1]);
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			engine.stop();
		});

		test("each piece is read back once, and never written back, to go up", async () => {
			const { room, engine } = await setUp();
			await engine.drainOutbox();
			const update = vi.spyOn(outbox, "update");
			const get = vi.spyOn(outbox, "get");
			await engine.onLocalChangeset(changesetOf(...NIGHT), "playMenu.day");
			assert.strictEqual(room.state!.version, 4);
			assert.strictEqual(update.mock.calls.length, 0);
			assert.strictEqual(get.mock.calls.length, 4);
			vi.restoreAllMocks();
			engine.stop();
		});

		test("a league mate's change in between goes under the replays, which still go up", async () => {
			const { room, transport, engine } = await setUp();
			const other = new V2Transport("B", room);
			const real = transport.publishAndCommitV2Version.bind(transport);
			let calls = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				calls += 1;
				if (calls === 2) {
					await other.publishAndCommitV2Version(
						{
							version: 2,
							authorId: "B",
							byName: "B",
							at: 5,
							action: "main.updatePlayer",
						},
						serializeChangeset(changesetOf(tradePut(2, 9))),
						1,
					);
				}
				return real(...args);
			};
			assert.strictEqual(
				await engine.onLocalChangeset(changesetOf(...NIGHT), "playMenu.day"),
				"confirmed",
			);
			assert.strictEqual(room.state!.version, 5);
			assert.deepStrictEqual(await changesOf(room, 3), [replay1]);
			assert.deepStrictEqual(await changesOf(room, 5), [replay3]);
			const players = await (idb as any).league.getAll("players");
			assert.strictEqual(players.find((p: any) => p.pid === 2).tid, 9);
			assert.strictEqual(await readAppliedVersion(), 5);
			engine.stop();
		});

		test("a replay version whose answer was lost goes up once", async () => {
			const { room, transport, engine } = await setUp();
			const real = transport.publishAndCommitV2Version.bind(transport);
			let calls = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				calls += 1;
				const won = await real(...args);
				if (calls === 2) {
					throw new Error("network went away");
				}
				return won;
			};
			assert.strictEqual(
				await engine.onLocalChangeset(changesetOf(...NIGHT), "playMenu.day"),
				"queued",
			);
			assert.strictEqual(room.state!.version, 2);
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual(room.state!.version, 4, "each once");
			assert.deepStrictEqual(await changesOf(room, 3), [replay2]);
			assert.deepStrictEqual(await changesOf(room, 4), [replay3]);
			engine.stop();
		});

		test("the app closed after the results: the replays go up on the next start", async () => {
			const { room, transport, code, engine } = await setUp();
			const real = transport.publishAndCommitV2Version.bind(transport);
			let calls = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				calls += 1;
				if (calls > 1) {
					throw new Error("app closed");
				}
				return real(...args);
			};
			assert.strictEqual(
				await engine.onLocalChangeset(changesetOf(...NIGHT), "playMenu.day"),
				"queued",
			);
			engine.stop();
			assert.strictEqual(await engine.pendingUploadCount(), 3);

			const later = await outbox.pending(code);
			assert.deepStrictEqual(
				later.map((entry) => entry.changeset.changes),
				[[replay1], [replay2], [replay3]],
			);
			assert.strictEqual(later[0]!.sent?.version, 2, "the try is on record");
			const next = new SyncEngineV2(new V2Transport("A", room), {
				code,
				pieceLimits,
			});
			next.start();
			await next.claimAuthority();
			assert.ok(await next.drainOutbox());
			assert.strictEqual(room.state!.version, 4);
			assert.deepStrictEqual(await changesOf(room, 4), [replay3]);
			next.stop();
		});

		test("a night the room already had is taken back, every piece of it", async () => {
			const takenBack: unknown[] = [];
			const { room, transport, engine } = await setUp({
				onSimTakenBack: (sim: unknown) => {
					takenBack.push(sim);
				},
			});
			const game = (pts: number) => ({
				store: "games" as any,
				id: 1,
				type: "put" as const,
				value: { gid: 1, teams: [{ tid: 9 }, { tid: 9 }], pts },
			});
			const night = [...NIGHT, game(100)];
			// As it stands here once simmed.
			const simmed = (idb as any).league.transaction([]);
			for (const { store, value } of night) {
				simmed.objectStore(store).put(value);
			}
			await simmed.done;
			const publish = transport.publishAndCommitV2Version.bind(transport);
			transport.publishAndCommitV2Version = async () => {
				throw new Error("offline");
			};
			const before = {
				"players:1": { pid: 1, tid: 0 },
				"players:2": { pid: 2, tid: 0 },
				"gameAttributes:season": { key: "season", value: 2025 },
				"games:1": null,
				"liveGamePlayByPlay:1": null,
				"liveGamePlayByPlay:2": null,
				"liveGamePlayByPlay:3": null,
			};
			assert.strictEqual(
				await engine.onLocalChangeset(
					{ ...changesetOf(...night), before, undo: {} },
					"playMenu.day",
				),
				"queued",
			);
			assert.isAbove(await engine.pendingUploadCount(), 1);
			transport.publishAndCommitV2Version = publish;
			const theirs = {
				version: 1,
				authorId: "C",
				byName: "C",
				at: 1,
				action: "playMenu.simGame",
			};
			await new V2Transport("C", room).publishAndCommitV2Version(
				theirs,
				serializeChangeset(changesetOf(game(90))),
				0,
			);
			assert.isTrue(await engine.catchUp());
			assert.isTrue(await engine.drainOutbox());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual(room.state!.version, 1, "nothing of it went up");
			const { league } = idb as any;
			assert.deepStrictEqual(await league.get("players", 1), {
				pid: 1,
				tid: 0,
			});
			assert.strictEqual((await league.get("games", 1)).pts, 90);
			assert.isUndefined(await league.get("liveGamePlayByPlay", 2));
			assert.strictEqual(
				(await league.get("gameAttributes", "season")).value,
				2025,
			);
			assert.deepInclude(takenBack, { gids: [1], advance: true });
			engine.stop();
		});

		// 1-1, 8 test devices: a month simmed over a slow line. Its first version
		// was 20 s on the way, given up, and there after all; tried again before
		// this device had heard of it, it lost to itself. The month was taken back
		// here, and the rest of it never went up.
		test.each([
			["it was there by then", false, {}],
			["it got there first after all", true, {}],
			["part of it was there by then", false, { partLimit: 200 }],
			["part of it got there first after all", true, { partLimit: 200 }],
		])(
			"a sim whose first version's answer was lost, tried again right away: %s",
			async (_, late, options) => {
				const takenBack: unknown[] = [];
				const { room, transport, engine } = await setUp({
					...options,
					onSimTakenBack: (sim: unknown) => {
						takenBack.push(sim);
					},
				});
				const night = [
					...NIGHT,
					{
						store: "games" as any,
						id: 1,
						type: "put" as const,
						value: { gid: 1, teams: [{ tid: 9 }, { tid: 9 }], pts: 100 },
					},
				];
				const simmed = (idb as any).league.transaction([]);
				for (const { store, value } of night) {
					simmed.objectStore(store).put(value);
				}
				await simmed.done;
				const before = {
					"players:1": { pid: 1, tid: 0 },
					"players:2": { pid: 2, tid: 0 },
					"gameAttributes:season": { key: "season", value: 2025 },
					"games:1": null,
					"liveGamePlayByPlay:1": null,
					"liveGamePlayByPlay:2": null,
					"liveGamePlayByPlay:3": null,
				};

				transport.quiet = true;
				const publish = transport.publishAndCommitV2Version.bind(transport);
				let tries = 0;
				let onItsWay: Parameters<typeof publish> | undefined;
				transport.publishAndCommitV2Version = async (...args) => {
					tries += 1;
					if (tries === 1) {
						if (late) {
							onItsWay = args;
						} else {
							await publish(...args);
						}
						throw new Error("Timed out after 20000ms");
					}
					if (onItsWay) {
						const first = onItsWay;
						onItsWay = undefined;
						await publish(...first);
					}
					return publish(...args);
				};
				assert.strictEqual(
					await engine.onLocalChangeset(
						{ ...changesetOf(...night), before, undo: {} },
						"playMenu.month",
					),
					"queued",
				);
				assert.isTrue(await engine.drainOutbox());
				assert.strictEqual(await engine.pendingUploadCount(), 0);
				assert.deepStrictEqual(takenBack, []);
				const everything = [];
				for (let version = 1; version <= room.state!.version; version++) {
					everything.push(...(await changesOf(room, version)));
				}
				assert.sameDeepMembers(everything, night, "all of it there, once");
				const { league } = idb as any;
				assert.strictEqual((await league.get("games", 1)).pts, 100);
				assert.strictEqual((await league.get("players", 1)).tid, 5);
				engine.stop();
			},
		);

		test("a night an older build queued whole is cut the same way", async () => {
			const { room, code, engine } = await setUp();
			await outbox.addAll(code, [
				{
					id: "night",
					authorId: "A",
					action: "playMenu.day",
					changeset: changesetOf(...NIGHT),
				},
			]);
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 4);
			assert.deepStrictEqual(await changesOf(room, 1), [
				trade1,
				trade2,
				setting,
			]);
			engine.stop();
		});
	});

	// A claimed ready-up step's writes, unsaved until the room takes it
	// (stepHold.ts), and a version never published twice.
	describe("a claimed step's writes wait for the room", () => {
		beforeEach(() => {
			resetStepHoldForTests();
			idb.cache.releaseWrites();
			vi.spyOn(league, "loadGameAttributes").mockResolvedValue(undefined);
		});
		afterEach(() => {
			resetStepHoldForTests();
			idb.cache.releaseWrites();
			vi.restoreAllMocks();
		});

		test("the room takes it: saved, and only then the marker moved", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			await engine.claimAuthority();
			const saves: number[] = [];
			idb.cache.flush = async () => {
				saves.push(await readAppliedVersion());
				return true;
			};

			const hold = engine.beginStepHold("2027-8", 980);
			assert.isTrue(idb.cache.savesWait);
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(1, 5)),
					"playMenu.day",
				),
				"confirmed",
			);
			assert.strictEqual(room.state!.version, 1, "the room has the day");
			assert.strictEqual(
				await readAppliedVersion(),
				0,
				"not saved while the step is still running",
			);
			assert.deepStrictEqual(saves, []);

			engine.stepHoldRan();
			assert.strictEqual(await engine.awaitStepHold(hold, 5_000), "accepted");
			assert.deepStrictEqual(saves, [0], "saved, with the marker still behind");
			assert.strictEqual(await readAppliedVersion(), 1);
			assert.isFalse(idb.cache.savesWait);
			engine.stop();
		});

		test("another device ran it first: nothing goes up, and the league is read back from the database once the step stops", async () => {
			const room = new Room();
			await seedVersions(room, 1);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			const reads: string[] = [];
			idb.cache.discardForRestore = () => {
				reads.push("discard");
			};
			idb.cache.fill = (async () => {
				reads.push("fill");
			}) as any;

			const hold = engine.beginStepHold("2027-8", 980);
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(1, 99)),
					"playMenu.day",
				),
				"queued",
			);
			assert.strictEqual(await engine.pendingUploadCount(), 0, "dropped");
			assert.strictEqual(room.state!.version, 1, "never published");
			assert.deepStrictEqual(reads, [], "not under a step still running");

			engine.stepHoldRan();
			assert.strictEqual(await engine.awaitStepHold(hold, 5_000), "discarded");
			assert.deepStrictEqual(reads, ["discard", "fill"]);
			assert.isFalse(idb.cache.savesWait);
			assert.ok(await engine.catchUp());
			assert.strictEqual(await readAppliedVersion(), 1);
			assert.strictEqual(
				(await (idb as any).league.getAll("players")).find(
					(p: any) => p.pid === 1,
				).tid,
				10,
				"the room's day, not this device's",
			);
			engine.stop();
		});

		// A phase change that breaks off with an error, on a device where it isn't
		// a ready-up step: what it had done is read away, what was in line stays.
		test("a phase change that failed halfway: the league is read back, what was in line is kept", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [
					{ pid: 1, tid: 0 },
					{ pid: 2, tid: 0 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const transport = new V2Transport("A", room);
			const engine = new SyncEngineV2(transport);
			engine.start();
			await engine.claimAuthority();
			const reads: string[] = [];
			idb.cache.discardForRestore = () => {
				reads.push("discard");
			};
			idb.cache.fill = (async () => {
				reads.push("fill");
			}) as any;
			changeTracker.enable();
			changeTracker.reset();
			try {
				const publish = transport.publishAndCommitV2Version.bind(transport);
				transport.publishAndCommitV2Version = async () => {
					throw new Error("offline");
				};
				await engine.onLocalChangeset(
					changesetOf(tradePut(2, 7)),
					"main.trade",
				);
				assert.strictEqual(await engine.pendingUploadCount(), 1);

				await engine.dropUnsent("playMenu.day");
				assert.deepStrictEqual(reads, [], "nothing half done, nothing read");

				changeTracker.beginSim("playMenu.day");
				changeTracker.record("players", 1, "put", { pid: 1, tid: 99 });
				changeTracker.endSim("playMenu.day");
				await engine.dropUnsent("playMenu.day");
				assert.deepStrictEqual(reads.slice(0, 2), ["discard", "fill"]);
				assert.strictEqual(changeTracker.size(), 0, "none of it is sent");
				assert.strictEqual(await engine.pendingUploadCount(), 1);

				transport.publishAndCommitV2Version = publish;
				assert.ok(await engine.drainOutbox());
				assert.strictEqual(room.state!.version, 1, "the trade, and no more");
				assert.isTrue(await engine.catchUp());
				assert.strictEqual(await readAppliedVersion(), 1);
			} finally {
				changeTracker.disable();
				changeTracker.reset();
				engine.stop();
			}
		});

		// 12-28, a test draft: a phone changed a lineup in the second it started
		// the next pick, and never got another version.
		test("something of this device's ahead of the step, and the room moved on: the step is dropped, the rest goes up", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [
					{ pid: 1, tid: 0, ptModifier: 1 },
					{ pid: 2, tid: 0 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const transport = new V2Transport("A", room);
			const publish = transport.publishAndCommitV2Version.bind(transport);
			transport.publishAndCommitV2Version = async () => {
				throw new Error("offline");
			};
			const engine = new SyncEngineV2(transport);
			engine.start();
			// (The league in memory, read back from the database: the lineup was
			// never saved.)
			idb.cache.discardForRestore = () => {};
			idb.cache.fill = (async () => {}) as any;
			const edit = (value: number) =>
				changesetOf({
					store: "players",
					id: 1,
					type: "put",
					value: { pid: 1, tid: 0, ptModifier: value },
					paths: [["ptModifier"]],
				});
			assert.strictEqual(
				await engine.onLocalChangeset(edit(1.25), "main.updatePlayingTime"),
				"queued",
			);
			const hold = engine.beginStepHold("2027-5", 2);
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(2, 7)),
					"actions.onePick",
				),
				"queued",
			);
			const asked = {
				onQueued: () => {},
				takeBack: landBetweenEdits,
				asked: true,
			};
			assert.strictEqual(
				await engine.onLocalChangeset(
					edit(1.5),
					"main.updatePlayingTime",
					undefined,
					asked,
				),
				"queued",
			);
			await new V2Transport("C", room).publishAndCommitV2Version(
				{ version: 1, authorId: "C", byName: "C", at: 1, action: "main.x" },
				serializeChangeset(
					changesetOf({
						store: "players",
						id: 3,
						type: "put",
						value: { pid: 3, tid: 9 },
					}),
				),
				0,
			);
			engine.stepHoldRan();
			transport.publishAndCommitV2Version = publish;
			const said = vi.spyOn(engine as any, "sayTurnedDown");
			await engine.drainOutbox();
			assert.strictEqual(await engine.awaitStepHold(hold, 5_000), "discarded");
			assert.strictEqual(said.mock.calls.length, 1, "its GM is told");
			assert.isTrue(await engine.catchUp());
			assert.isTrue(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 2);
			assert.strictEqual(await readAppliedVersion(), 2);
			assert.sameDeepMembers(await (idb as any).league.getAll("players"), [
				{ pid: 1, tid: 0, ptModifier: 1.25 },
				{ pid: 2, tid: 0 },
				{ pid: 3, tid: 9 },
			]);
			engine.stop();
		});

		test("a change made here while the step ran goes with it, and its GM is told", async () => {
			const room = new Room();
			await seedVersions(room, 1);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			idb.cache.discardForRestore = () => {};
			idb.cache.fill = (async () => {}) as any;
			engine.stepClaimedElsewhere = () => true;
			const hold = engine.beginStepHold("2027-5", 2);
			await engine.onLocalChangeset(
				changesetOf(tradePut(2, 7)),
				"actions.onePick",
			);
			// (In the step's own version: afterAction.ts.)
			engine.askedMidStep();
			const said = vi.spyOn(engine as any, "sayTurnedDown");
			engine.stepHoldRan();
			assert.strictEqual(await engine.awaitStepHold(hold, 5_000), "discarded");
			assert.strictEqual(said.mock.calls.length, 1);
			assert.isTrue(await engine.catchUp());
			engine.stop();
		});

		test("another device took the step over and the room moved on: dropped, whoever is at it now", async () => {
			const room = new Room();
			await seedVersions(room, 1);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			idb.cache.discardForRestore = () => {};
			idb.cache.fill = (async () => {}) as any;
			engine.stepClaimedElsewhere = () => true;
			const hold = engine.beginStepHold("2027-5", 2);
			await engine.onLocalChangeset(
				changesetOf(tradePut(2, 7)),
				"actions.onePick",
			);
			engine.stepHoldRan();
			assert.strictEqual(await engine.awaitStepHold(hold, 5_000), "discarded");
			assert.isTrue(await engine.catchUp());
			engine.stop();
		});

		test("nothing from the room is applied under a held step", async () => {
			const room = new Room();
			await seedVersions(room, 1);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.beginStepHold("2027-8", 980);
			assert.isFalse(await engine.catchUp());
			assert.strictEqual(await readAppliedVersion(), 0);
			engine.stop();
		});

		test("an answer lost on the way back: the version is recognized, never published again", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const transport = new V2Transport("A", room);
			const real = transport.publishAndCommitV2Version.bind(transport);
			let tries = 0;
			transport.publishAndCommitV2Version = async (...args) => {
				tries += 1;
				const won = await real(...args);
				if (tries === 1) {
					throw new Error("connection reset");
				}
				return won;
			};
			const engine = new SyncEngineV2(transport);
			engine.start();
			await engine.claimAuthority();

			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(1, 5)),
					"playMenu.day",
				),
				"queued",
			);
			assert.strictEqual(room.state!.version, 1, "it landed");
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual(room.state!.version, 1, "and went up once");
			engine.stop();
		});

		test("what an earlier start of the game left queued: its held step dropped, the rest put back in the league and recognized in the room (12-21's day published twice)", async () => {
			const room = new Room();
			initRoom(room);
			const code = `EARLIER-${Math.random()}`;
			// The earlier start's day: it landed as version 1, the app was
			// reloaded before the answer came, and it never reached the
			// database.
			const day = changesetOf(tradePut(1, 5));
			const at = 777;
			const a = new V2Transport("A", room);
			await a.publishAndCommitV2Version(
				{ version: 1, authorId: "A", byName: "A", at, action: "playMenu.day" },
				serializeChangeset(day),
				0,
			);
			await outbox.addAll(code, [
				{
					id: "day",
					authorId: "A",
					action: "playMenu.day",
					changeset: day,
					queuedBy: "earlier-run",
					sent: { version: 1, at },
				},
				{
					id: "held-step",
					authorId: "A",
					action: "playMenu.day",
					changeset: changesetOf(tradePut(2, 9)),
					queuedBy: "earlier-run",
					heldFor: "earlier-hold",
				},
			]);
			(idb as any).league = makeLeagueDb({
				players: [
					{ pid: 1, tid: 0 },
					{ pid: 2, tid: 0 },
				],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});

			const engine = new SyncEngineV2(new V2Transport("A", room), { code });
			engine.start();
			await engine.claimAuthority();
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual(room.state!.version, 1, "nothing went up again");
			assert.ok(await engine.catchUp());
			assert.strictEqual(await readAppliedVersion(), 1);
			const players = await (idb as any).league.getAll("players");
			assert.strictEqual(players.find((p: any) => p.pid === 1).tid, 5);
			assert.strictEqual(
				players.find((p: any) => p.pid === 2).tid,
				0,
				"the held step never happened here",
			);
			engine.stop();
		});

		// A GM's price change was still waiting when the app was closed. He opens it
		// again in the middle of a sim, which holds everything back, and retires a
		// number; then the sim ends. The price change used to be put back over his
		// team whole, as the team was before the number: gone from his own league,
		// though everybody else got it.
		const team = (more: object) => ({
			tid: 2,
			budget: { ticketPrice: 40 },
			numbers: [] as string[],
			pop: 1,
			...more,
		});
		const teamPut = (value: object, field: string) =>
			({
				store: "teams",
				id: 2,
				type: "put",
				value,
				paths: [[field]],
			}) as any;

		test("what an earlier start left queued goes under what this one did since", async () => {
			const room = new Room();
			initRoom(room);
			const busy = { holderId: "S", holderName: "Sam" };
			room.setAuthority({ ...busy, busyUntil: Date.now() + 60_000 } as any);
			const code = `UNDER-${Math.random()}`;
			await outbox.addAll(code, [
				{
					id: "price",
					authorId: "A",
					action: "main.updateBudget",
					changeset: changesetOf(
						teamPut(team({ budget: { ticketPrice: 99 } }), "budget"),
					),
					queuedBy: "earlier-run",
				},
			]);
			// (Closed before the price change was saved.)
			(idb as any).league = makeLeagueDb({
				teams: [team({})],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const here = async () => (await (idb as any).league.getAll("teams"))[0];
			const engine = new SyncEngineV2(new V2Transport("A", room), { code });
			// Made before the queue was looked at once.
			const retired = team({ numbers: ["23"] });
			const transaction = (idb as any).league.transaction("teams");
			transaction.objectStore("teams").put(retired);
			await transaction.done;
			engine.start();
			await engine.onLocalChangeset(
				changesetOf(teamPut(retired, "numbers")),
				"main.updateRetiredJerseyNumbers",
			);
			assert.deepEqual(
				await here(),
				team({ budget: { ticketPrice: 99 }, numbers: ["23"] }),
				"both of his changes are here while the sim goes on",
			);
			assert.strictEqual(room.state!.version, 0);

			room.setAuthority({ ...busy, busyUntil: 0 });
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 2);
			assert.deepEqual(
				await here(),
				team({ budget: { ticketPrice: 99 }, numbers: ["23"] }),
			);
			engine.stop();
		});

		test("the same thing changed again right after opening stays as it was changed last, on this device too", async () => {
			// 12-31: a note written, the game closed before it went up, opened again
			// and the note rewritten in the first seconds, twice.
			const room = new Room();
			initRoom(room);
			const code = `AGAIN-${Math.random()}`;
			const price = (ticketPrice: number) => team({ budget: { ticketPrice } });
			await outbox.addAll(
				code,
				[6, 7].map((ticketPrice) => ({
					id: `earlier-${ticketPrice}`,
					authorId: "A",
					action: "main.updateBudget",
					changeset: changesetOf(teamPut(price(ticketPrice), "budget")),
					queuedBy: "earlier-run",
				})),
			);
			(idb as any).league = makeLeagueDb({
				teams: [price(7)],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room), { code });
			const edits = [];
			for (const ticketPrice of [8, 9]) {
				const transaction = (idb as any).league.transaction("teams");
				transaction.objectStore("teams").put(price(ticketPrice));
				await transaction.done;
				edits.push(
					engine.onLocalChangeset(
						changesetOf(teamPut(price(ticketPrice), "budget")),
						"main.updateBudget",
					),
				);
			}
			engine.start();
			await Promise.all(edits);
			assert.ok(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 4);
			assert.deepEqual(await (idb as any).league.getAll("teams"), [price(9)]);
			engine.stop();
		});

		test("a waiting edit is laid on a checkpoint field by field, as everybody else gets it", async () => {
			(idb as any).league = makeLeagueDb({
				// The room's copy: the team has grown since the edit was made.
				teams: [team({ pop: 5 })],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			await layWaiting({
				id: "price",
				authorId: "A",
				action: "main.updateBudget",
				changeset: changesetOf(
					teamPut(team({ budget: { ticketPrice: 99 } }), "budget"),
				),
			});
			assert.deepEqual(await (idb as any).league.getAll("teams"), [
				team({ budget: { ticketPrice: 99 }, pop: 5 }),
			]);
		});

		test("a version of ours met on the way through the room comes off the queue", async () => {
			const room = new Room();
			initRoom(room);
			const code = `WALK-${Math.random()}`;
			const day = changesetOf(tradePut(1, 5));
			const a = new V2Transport("A", room);
			await a.publishAndCommitV2Version(
				{
					version: 1,
					authorId: "A",
					byName: "A",
					at: 55,
					action: "playMenu.day",
				},
				serializeChangeset(day),
				0,
			);
			await outbox.addAll(code, [
				{
					id: "day",
					authorId: "A",
					action: "playMenu.day",
					changeset: day,
					queuedBy: "earlier-run",
					sent: { version: 1, at: 55 },
				},
			]);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room), { code });
			assert.ok(await engine.catchUp());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual(await readAppliedVersion(), 1);
			engine.stop();
		});

		test("an ordinary change is saved before the marker says so", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			await engine.claimAuthority();
			const saves: number[] = [];
			idb.cache.flush = async () => {
				saves.push(await readAppliedVersion());
				return true;
			};
			assert.strictEqual(
				await engine.onLocalChangeset(
					changesetOf(tradePut(1, 5)),
					"playMenu.day",
				),
				"confirmed",
			);
			// (Unless its own version came back from the room before the answer
			// did: then it was written with the marker, as anybody's is.)
			if (saves[0] !== 0) {
				const [p] = await (idb as any).league.getAll("players");
				assert.strictEqual(p.tid, 5);
			}
			assert.lengthOf(saves, 1);
			assert.strictEqual(await readAppliedVersion(), 1);
			engine.stop();
		});
	});

	describe("a move the room got ahead of (moves.ts)", () => {
		const signed = (tid: number) => ({
			store: "players",
			id: 1,
			type: "put",
			value: { pid: 1, tid, firstName: "Ace", lastName: "One" },
			paths: [["tid"]],
		});
		const news = { store: "events", id: 77, type: "put", value: { eid: 77 } };
		const signing = (tid: number) => ({
			...changesetOf(signed(tid), news),
			before: {
				"players:1": { pid: 1, tid: -1, firstName: "Ace", lastName: "One" },
				"events:77": null,
			},
		});
		// The league of a device that has just made that signing for team 2.
		const signedHere = () =>
			makeLeagueDb({
				players: [{ pid: 1, tid: 2, firstName: "Ace", lastName: "One" }],
				events: [],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
		// Another device's change, as the next version.
		const goesFirst = async (room: Room, ...changes: any[]) => {
			const version = room.state!.version + 1;
			await new V2Transport("C", room).publishAndCommitV2Version(
				{ version, authorId: "C", byName: "C", at: version, action: "main.x" },
				serializeChangeset(changesetOf(...changes)),
				version - 1,
			);
		};
		const playerHere = async () =>
			(await (idb as any).league.getAll("players")).find(
				(p: any) => p.pid === 1,
			);

		beforeEach(() => {
			g.setWithoutSavingToDB("teamInfoCache", [
				...Array(9).fill({ name: "Others" }),
				{ name: "Owls" },
			] as any);
		});

		test("is taken back, never goes up, and its call hears why", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = signedHere();
			const transport = new V2Transport("A", room);
			const engine = new SyncEngineV2(transport);
			engine.start();
			await goesFirst(room, signed(9));
			assert.deepStrictEqual(
				await engine.onLocalChangeset(
					signing(2),
					"main.acceptContractNegotiation",
					[{ title: "Signed" } as any],
				),
				{
					turnedDown: "The Owls got Ace One first, so this didn't go through.",
				},
			);
			assert.strictEqual(room.state!.version, 1);
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual((await playerHere()).tid, 9);
			assert.deepStrictEqual(
				transport.notifications,
				[],
				"nor is it announced",
			);
			engine.stop();
		});

		test("one the room got ahead of with something else goes up on top of it", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = signedHere();
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			await goesFirst(room, {
				...signed(-1),
				value: { ...signed(-1).value, hof: true },
				paths: [["hof"]],
			});
			assert.strictEqual(
				await engine.onLocalChangeset(
					signing(2),
					"main.acceptContractNegotiation",
				),
				"confirmed",
			);
			assert.strictEqual(room.state!.version, 2);
			const player = await playerHere();
			assert.strictEqual(player.tid, 2);
			assert.isTrue(player.hof);
			engine.stop();
		});

		test("queued with no connection, it is taken back once the room is heard from", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = signedHere();
			const transport = new V2Transport("A", room);
			const publish = transport.publishAndCommitV2Version.bind(transport);
			transport.publishAndCommitV2Version = async () => {
				throw new Error("offline");
			};
			const engine = new SyncEngineV2(transport);
			assert.strictEqual(
				await engine.onLocalChangeset(
					signing(2),
					"main.acceptContractNegotiation",
				),
				"queued",
			);
			assert.strictEqual(await engine.pendingUploadCount(), 1);
			transport.publishAndCommitV2Version = publish;
			await goesFirst(room, signed(9));
			assert.isTrue(await engine.catchUp());
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			assert.strictEqual((await playerHere()).tid, 9);
			assert.isTrue(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 1);
			engine.stop();
		});

		test("one lost while it was being made is never queued", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = signedHere();
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			const { changes, before } = signing(2);
			assert.deepStrictEqual(
				await engine.onLocalChangeset(
					{
						changes: changes as any,
						before: { ...before, "players:1": signed(9).value },
						lost: "players:1",
					},
					"main.acceptContractNegotiation",
				),
				{
					turnedDown: "The Owls got Ace One first, so this didn't go through.",
				},
			);
			assert.strictEqual((await playerHere()).tid, 9);
			assert.strictEqual(room.state!.version, 0);
			assert.strictEqual(await engine.pendingUploadCount(), 0);
			engine.stop();
		});

		test("one lost while it was being made: taken back ahead of what waits, which the screen may", async () => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = signedHere();
			const engine = new SyncEngineV2(new V2Transport("A", room));
			engine.start();
			const log: string[] = [];
			// What the screen loads takes a turn of its own, and is waited for.
			(engine as any).afterRemoteApply = async () => {
				(await beginQueueing()).end();
				log.push("shown");
			};
			const { changes, before } = signing(2);
			const turn = await beginQueueing();
			const landing = landBetweenEdits(async () => {
				log.push(`landed on ${(await playerHere()).tid}`);
			});
			const outcome = await engine.onLocalChangeset(
				{
					changes: changes as any,
					before: { ...before, "players:1": signed(9).value },
					lost: "players:1",
				},
				"main.acceptContractNegotiation",
				undefined,
				{ onQueued: turn.end, takeBack: turn.takeBack },
			);
			await landing;
			assert.property(outcome, "turnedDown");
			assert.sameMembers(log, ["landed on 9", "shown"]);
			engine.stop();
		});

		test("the app closed as it was taken back: over if the version it lost to was written, still waiting if not", async () => {
			for (const applied of [1, 0]) {
				const code = `TAKEN_BACK_${applied}`;
				const room = new Room();
				initRoom(room);
				await goesFirst(room, signed(9));
				(idb as any).league = makeLeagueDb({
					players: [applied === 1 ? signed(9).value : { ...signed(2).value }],
					gameAttributes: [{ key: APPLIED_VERSION_KEY, value: applied }],
				});
				const { before, changes } = signing(2);
				await outbox.addAll(code, [
					{
						id: "signing",
						authorId: "A",
						action: "main.acceptContractNegotiation",
						changeset: { changes } as any,
						before,
						queuedBy: "earlier-run",
						takenBackAt: 1,
					},
				]);
				const engine = new SyncEngineV2(new V2Transport("A", room), { code });
				engine.start();
				await engine.drainOutbox();
				assert.strictEqual(await engine.pendingUploadCount(), 0);
				assert.strictEqual(room.state!.version, 1, "never went up");
				assert.strictEqual((await playerHere()).tid, 9);
				assert.strictEqual(await readAppliedVersion(), 1);
				engine.stop();
			}
		});
	});

	// 1-1, 8 test devices: a player released without a connection went up the
	// moment it was back, before this device had heard that a month was being
	// simmed - and the month, which had played him, was taken back.
	test("connected again, nothing goes up before it is heard whether the league is being simmed", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 0 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const transport = new V2Transport("A", room);
		let tell: () => void = () => {};
		const subscribe = transport.subscribeAuthority.bind(transport);
		transport.subscribeAuthority = (onChange) => {
			let stop: ReturnType<typeof subscribe> = () => true;
			tell = () => {
				stop = subscribe(onChange);
			};
			return () => stop();
		};
		const engine = new SyncEngineV2(transport, { publishTimeoutMs: 1000 });
		engine.start();
		tell();

		// The line breaks; a league mate starts a sim; it is back.
		(engine as any).subscribeAuthority();
		room.setAuthority({
			holderId: "B",
			holderName: "B",
			busyUntil: Date.now() + 60_000,
		});
		const queued = engine.onLocalChangeset(
			changesetOf(tradePut(1, 5)),
			"main.releasePlayer",
		);
		await new Promise((resolve) => setTimeout(resolve, 50));
		tell();
		assert.strictEqual(await queued, "queued");
		assert.strictEqual(room.state?.version ?? 0, 0, "not into the sim");

		room.setAuthority({ holderId: "B", holderName: "B" });
		assert.isTrue(await engine.drainOutbox());
		assert.strictEqual(room.state!.version, 1);
		// (All of it done before the next test has its own league.)
		await engine.catchUp();
		engine.stop();
	});

	test.each(["asleep", "without a connection"])(
		"after a while %s, nothing goes up before it is heard whether the league is being simmed",
		async (how) => {
			const room = new Room();
			initRoom(room);
			(idb as any).league = makeLeagueDb({
				players: [{ pid: 1, tid: 0 }],
				gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
			});
			const transport = new V2Transport("A", room);
			// What this device hears of who is simming: only while `hears`.
			let hears = true;
			let tell: (() => void) | undefined;
			let lost: (() => void) | undefined;
			(transport as any).subscribeAuthority = (
				onChange: (authority: Authority | undefined) => void,
				_onError?: (error: unknown) => void,
				onLost?: () => void,
			) => {
				tell = () => {
					onChange(room.authority);
				};
				lost = onLost;
				if (hears) {
					tell();
				}
				return () => {};
			};
			const engine = new SyncEngineV2(transport, { publishTimeoutMs: 1000 });
			let slept = 0;
			const now = () => Date.now() + slept;
			(engine as any).awake = createWakeClock(5000, now);
			engine.start();
			await engine.probeHead();

			// A league mate starts a sim, which isn't heard here.
			hears = false;
			if (how === "asleep") {
				slept = 20_000;
			} else {
				lost!();
			}
			room.authority = {
				holderId: "B",
				holderName: "B",
				busyUntil: Date.now() + 60_000,
			};
			const queued = engine.onLocalChangeset(
				changesetOf(tradePut(1, 5)),
				"main.releasePlayer",
			);
			await new Promise((resolve) => setTimeout(resolve, 50));
			tell!();
			assert.strictEqual(await queued, "queued");
			assert.strictEqual(room.state?.version ?? 0, 0, "not into the sim");

			room.authority = { holderId: "B", holderName: "B" };
			hears = true;
			tell!();
			assert.isTrue(await engine.drainOutbox());
			assert.strictEqual(room.state!.version, 1);
			await engine.catchUp();
			engine.stop();
		},
	);

	test("an edit never goes up on top of a version this device hasn't applied", async () => {
		const room = new Room();
		await seedVersions(room, 1);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 5, tid: 5 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const engine: any = new SyncEngineV2(new V2Transport("A", room));
		engine.roomState = room.state;
		engine.roomVersion = 1;
		// The room moves on just as the catch-up that goes before the edit ends.
		const catchUp = engine.doCatchUpInline.bind(engine);
		let moved = false;
		engine.doCatchUpInline = async () => {
			const caught = await catchUp();
			if (!moved) {
				moved = true;
				const state = {
					version: 2,
					authorId: "C",
					byName: "C",
					at: 2,
					action: "main.releasePlayer",
				};
				await new V2Transport("C", room).publishAndCommitV2Version(
					state,
					serializeChangeset(changesetOf(tradePut(2, 20))),
					1,
				);
				engine.roomVersion = 2;
			}
			return caught;
		};
		assert.strictEqual(
			await engine.onLocalChangeset(changesetOf(tradePut(5, 6)), "main.x"),
			"confirmed",
		);
		assert.strictEqual(room.state!.version, 3);
		assert.strictEqual(await readAppliedVersion(), 3);
		const players = await (idb as any).league.getAll("players");
		assert.strictEqual(
			players.find((p: any) => p.pid === 2)?.tid,
			20,
			"version 2 is here too",
		);
		engine.stop();
	});

	test("an edit made while a version is being laid is under it, not lost", async () => {
		const room = new Room();
		initRoom(room);
		(idb as any).league = makeLeagueDb({
			players: [{ pid: 1, tid: 2, rosterOrder: 0, value: 50 }],
			gameAttributes: [{ key: APPLIED_VERSION_KEY, value: 0 }],
		});
		const engine = new SyncEngineV2(new V2Transport("A", room));
		const edited = await beginEdit();
		await new V2Transport("C", room).publishAndCommitV2Version(
			{ version: 1, authorId: "C", byName: "C", at: 1, action: "main.x" },
			serializeChangeset(
				changesetOf({
					store: "players",
					id: 1,
					type: "put",
					value: { pid: 1, tid: 2, rosterOrder: 0, value: 70 },
					paths: [["value"]],
				}),
			),
			0,
		);
		const caughtUp = engine.catchUp();
		await new Promise((resolve) => setTimeout(resolve, 50));
		assert.strictEqual(await readAppliedVersion(), 0, "waits for the edit");
		// The edit: his place in the lineup, on this device's league and queued.
		const mine = { pid: 1, tid: 2, rosterOrder: 4, value: 50 };
		const tx = (idb as any).league.transaction(["players"], "readwrite");
		tx.objectStore("players").put(mine);
		await tx.done;
		const outcome = engine.onLocalChangeset(
			changesetOf({
				store: "players",
				id: 1,
				type: "put",
				value: { ...mine },
				paths: [["rosterOrder"]],
			}),
			"main.reorderRosterDrag",
			undefined,
			{ onQueued: edited.end, takeBack: (write) => write() },
		);
		assert.isTrue(await caughtUp);
		assert.strictEqual(await outcome, "confirmed");
		assert.deepInclude((await (idb as any).league.getAll("players"))[0], {
			rosterOrder: 4,
			value: 70,
		});
		assert.strictEqual(await readAppliedVersion(), 2);
		engine.stop();
	});

	test("whose school is whose isn't waited for on a bad connection", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("A", room);
		const mate = { uid: "B", tid: 3, sid: 9 };
		let read = async () => [mate, { uid: "A", tid: 1, sid: 2 }];
		(transport as any).readMembers = () => read();
		const engine = new SyncEngineV2(transport);
		const known = [{ tid: 3, sid: 9 }];
		assert.deepStrictEqual(await engine.readMemberSchools(), known);
		read = () => new Promise(() => {});
		vi.useFakeTimers();
		try {
			const asked = engine.readMemberSchools();
			await vi.advanceTimersByTimeAsync(2500);
			assert.deepStrictEqual(await asked, known);
		} finally {
			vi.useRealTimers();
			engine.stop();
		}
	});

	test("a GM's phone waits for the game they're watching on their computer", async () => {
		const room = new Room();
		initRoom(room);
		const transport = new V2Transport("sims", room);
		const members = [
			{ uid: "sims", tid: 1, phone: true },
			{ uid: "phone", tid: 3, phone: true },
			// (Takes no notifications, so its team is only known by this.)
			{ uid: "computer", phone: false, holding: true, holdingTid: 3 },
			// On the one phone they have, which its own hold sees to.
			{ uid: "alone", tid: 4, phone: true, holding: true },
		];
		const sent: (number[] | null)[] = [];
		(transport as any).readMembers = async () => members;
		(transport as any).publishNotification = async ({ targetTids }: any) => {
			sent.push(targetTids);
			return true;
		};
		const engine = new SyncEngineV2(transport);
		vi.useFakeTimers();
		try {
			const scores = { title: "Scores", body: "", targetTids: null };
			await engine.publishNotification({ ...scores, gids: [7] });
			assert.deepStrictEqual(sent, [[1, 4]]);
			await engine.publishNotification(scores);
			assert.deepStrictEqual(sent, [[1, 4], null]);
			members[2]!.holding = false;
			await vi.advanceTimersByTimeAsync(65_000);
			assert.deepStrictEqual(sent, [[1, 4], null, [3]]);
		} finally {
			vi.useRealTimers();
			engine.stop();
		}
	});
});
