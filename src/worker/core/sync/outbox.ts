import { openDB, type IDBPDatabase } from "@dumbmatter/idb";
import type { ChangesetEntry } from "./types.ts";

// A durable, room-scoped queue of change-log entries that have been produced but
// not yet CONFIRMED uploaded to Firestore.
//
// Publishing is fire-and-forget and can be interrupted: the tab is backgrounded
// or closed mid-upload, which kills any in-flight writes. That's especially bad
// for a chunked bulk change like a season rollover, where some chunks land and
// others don't - leaving a broken batch in the shared log that strands every
// follower. Persisting each entry here BEFORE the upload, and removing it only
// once Firestore confirms, means an interrupted upload simply finishes on the
// next launch instead of corrupting the room.
//
// This lives in its OWN IndexedDB database, isolated from the league and meta
// DBs, so it can never affect existing data. Adding an entry is a required part
// of publishing in a synced room: if we can't durably record the upload intent,
// the caller must treat the sync handoff as failed rather than pretending the
// change is safely queued. Cleanup operations are allowed to be best-effort,
// because a leftover entry simply retries idempotently later.

const DB_NAME = "bbgm-sync-outbox";
const STORE = "entries";
// Push notifications waiting for the data they announce. A push saying
// "Celtics 115" is a promise that the other devices can go see that game; if
// the changeset behind it is still sitting in this outbox, the promise is a
// lie - the classic form being a phone that knows the score of a game the
// room never received, because the simmer backgrounded the app mid-upload.
// So notifications are keyed to the LAST entry of their changeset and fire
// only when that entry is confirmed in the log - surviving app restarts the
// same way the entries themselves do.
const NOTIFICATIONS_STORE = "notifications";

type NotificationRow = {
	key: string; // the last entry id of the changeset these announce
	code: string;
	notifications: unknown[];
	createdAt: number;
};

type OutboxRow = {
	key: string; // the entry's stable id (unique)
	code: string; // room code, so we only ever flush the current room's backlog
	entry: Omit<ChangesetEntry, "seq">;
	createdAt: number;
	// Strictly monotonic enqueue position. createdAt alone can collide within a
	// millisecond (a chunked bulk enqueues many rows back to back), and the drain
	// MUST publish in exact enqueue order - with whole-record last-write-wins, an
	// older value published after a newer one would roll the room back.
	order?: number;
};

// Monotonic order allocator: never goes backwards, even across sessions (a new
// session starts from the current clock, which is past any previous order
// unless the clock regressed - and then max() still keeps it monotonic).
let lastOrder = 0;
const nextOrder = () => {
	lastOrder = Math.max(Date.now(), lastOrder + 1);
	return lastOrder;
};

const rowOrder = (row: OutboxRow) => row.order ?? row.createdAt;

let dbPromise: Promise<IDBPDatabase> | undefined;

const getDB = () => {
	if (!dbPromise) {
		dbPromise = openDB(DB_NAME, 2, {
			upgrade(db, oldVersion) {
				if (oldVersion < 1) {
					const store = db.createObjectStore(STORE, { keyPath: "key" });
					store.createIndex("code", "code");
				}
				if (oldVersion < 2) {
					db.createObjectStore(NOTIFICATIONS_STORE, { keyPath: "key" });
				}
			},
		});
	}
	return dbPromise;
};

const bestEffort = async <T>(fn: () => Promise<T>): Promise<T | undefined> => {
	try {
		return await fn();
	} catch (error) {
		console.error("[sync] outbox operation failed", error);
		return undefined;
	}
};

export const outbox = {
	// Record an entry as "trying to upload". NOT best-effort: if this throws, the
	// caller must treat the change as not-yet-safe (and keep it for retry another
	// way), because durability here is the whole guarantee.
	async add(code: string, entry: Omit<ChangesetEntry, "seq">) {
		const db = await getDB();
		await db.put(STORE, {
			key: entry.id,
			code,
			entry,
			createdAt: Date.now(),
			order: nextOrder(),
		} satisfies OutboxRow);
	},

	// Record a whole batch of entries in ONE IndexedDB transaction, so a chunked
	// bulk change is durable all-or-nothing. Enqueueing chunks one by one left a
	// window where a failure (or a killed tab) mid-loop stranded a PARTIAL batch
	// in the outbox: its chunks published, but the batch could never complete on
	// receivers - and an incomplete batch pins every follower's watermark. Same
	// durability contract as add(): if this throws, NOTHING was queued and the
	// caller must retain the changes for retry.
	async addAll(code: string, entries: Omit<ChangesetEntry, "seq">[]) {
		const db = await getDB();
		const tx = db.transaction(STORE, "readwrite");
		for (const entry of entries) {
			void tx.store.put({
				key: entry.id,
				code,
				entry,
				createdAt: Date.now(),
				order: nextOrder(),
			} satisfies OutboxRow);
		}
		await tx.done;
	},

	// Rewrite a queued entry in place - its place in the queue kept - after a
	// version that arrived underneath it was layered under it (applyVersion's
	// resolveWrites). An entry no longer queued stays gone.
	async update(entry: Omit<ChangesetEntry, "seq">) {
		const db = await getDB();
		const tx = db.transaction(STORE, "readwrite");
		const row = (await tx.store.get(entry.id)) as OutboxRow | undefined;
		if (row) {
			await tx.store.put({ ...row, entry });
		}
		await tx.done;
	},

	// One queued entry, by id - without reading the rest of the queue.
	async get(id: string): Promise<Omit<ChangesetEntry, "seq"> | undefined> {
		const db = await getDB();
		const row = (await db.get(STORE, id)) as OutboxRow | undefined;
		return row?.entry;
	},

	// A queued entry cut into pieces, in its place in the queue, in ONE
	// transaction: all of them queued or none. The pieces take the places
	// between the entry's and the next one's (orders are whole numbers apart).
	async replace(id: string, pieces: Omit<ChangesetEntry, "seq">[]) {
		const db = await getDB();
		const tx = db.transaction(STORE, "readwrite");
		const row = (await tx.store.get(id)) as OutboxRow | undefined;
		if (row) {
			const order = rowOrder(row);
			await tx.store.delete(id);
			for (const [i, entry] of pieces.entries()) {
				void tx.store.put({
					key: entry.id,
					code: row.code,
					entry,
					createdAt: row.createdAt,
					order: order + i / pieces.length,
				} satisfies OutboxRow);
			}
		}
		await tx.done;
	},

	// Mark an entry as confirmed uploaded.
	async remove(id: string) {
		await bestEffort(async () => {
			const db = await getDB();
			await db.delete(STORE, id);
		});
	},

	// Everything still pending for a room, in exact enqueue order (i.e. the order
	// they MUST publish in).
	async pending(code: string): Promise<Omit<ChangesetEntry, "seq">[]> {
		const db = await getDB();
		const rows = (await db.getAllFromIndex(STORE, "code", code)) as OutboxRow[];
		rows.sort((a, b) => rowOrder(a) - rowOrder(b));
		return rows.map((r) => r.entry);
	},

	// How many entries are still pending for a room (drives the header's
	// "queued" indicator).
	async count(code: string): Promise<number> {
		const db = await getDB();
		const rows = await db.getAllKeysFromIndex(STORE, "code", code);
		return rows.length;
	},

	// Drop a QUEUED ADVANCE (a bulk changeset carrying a phase or season write)
	// that has sat unconfirmed longer than maxAgeMs. An advance describes one
	// specific moment in the league; days later the room has long since moved
	// past that moment, and re-publishing it does nothing but harm - each
	// re-publish restamps the same log docs with fresh server timestamps, so
	// the stale advance sits permanently at the HEAD of the log, every device
	// that reloads re-fetches it, and the room gets dragged through the old
	// offseason again and again. (Receivers decline it too, but the log should
	// stop being re-poisoned at the source.) Ordinary edits keep the long
	// prune window: a late roster tweak is idempotent and harmless.
	async pruneStaleAdvances(code: string, maxAgeMs: number): Promise<number> {
		let dropped = 0;
		await bestEffort(async () => {
			const db = await getDB();
			const cutoff = Date.now() - maxAgeMs;
			const rows = (await db.getAllFromIndex(
				STORE,
				"code",
				code,
			)) as OutboxRow[];
			const isAdvance = (row: OutboxRow) => {
				const entry = row.entry;
				const attrs =
					entry.attrs ??
					entry.changeset?.changes
						?.filter((c) => c.store === "gameAttributes")
						.map((c) => (c.value as { key?: string } | undefined)?.key ?? "");
				return (
					attrs !== undefined &&
					(attrs.includes("phase") || attrs.includes("season"))
				);
			};
			// Drop whole batches, never individual chunks - a batch with one chunk
			// dropped can never assemble, which is its own corruption.
			const staleBatchIds = new Set<string>();
			for (const row of rows) {
				if (
					row.createdAt < cutoff &&
					row.entry.batchId !== undefined &&
					isAdvance(row)
				) {
					staleBatchIds.add(row.entry.batchId);
				}
			}
			const stale = rows.filter(
				(row) =>
					(row.entry.batchId !== undefined &&
						staleBatchIds.has(row.entry.batchId)) ||
					(row.entry.batchId === undefined &&
						row.createdAt < cutoff &&
						isAdvance(row)),
			);
			if (stale.length === 0) {
				return;
			}
			const tx = db.transaction(STORE, "readwrite");
			for (const row of stale) {
				await tx.store.delete(row.key);
			}
			await tx.done;
			dropped = stale.length;
		});
		return dropped;
	},

	// Bind notifications to an entry id, durably, BEFORE the drain runs - so an
	// app killed mid-upload still announces the change when the entry lands on
	// the next launch. Best-effort: a lost push is an annoyance, not a
	// correctness problem, and it must never fail the publish itself.
	async addNotifications(code: string, key: string, notifications: unknown[]) {
		await bestEffort(async () => {
			const db = await getDB();
			await db.put(NOTIFICATIONS_STORE, {
				key,
				code,
				notifications,
				createdAt: Date.now(),
			} satisfies NotificationRow);
		});
	},

	// Claim the notifications bound to a just-confirmed entry. Removes the row
	// first, so however many times an entry re-confirms (a hung removal makes it
	// re-publish idempotently), its pushes fire at most once.
	async takeNotifications(id: string): Promise<unknown[] | undefined> {
		return await bestEffort(async () => {
			const db = await getDB();
			const row = (await db.get(NOTIFICATIONS_STORE, id)) as
				| NotificationRow
				| undefined;
			if (!row) {
				return undefined;
			}
			await db.delete(NOTIFICATIONS_STORE, id);
			return row.notifications;
		});
	},

	// Drop entries older than maxAgeMs (e.g. a room the user never came back to),
	// so a permanently-failed upload can't make the outbox grow forever.
	async prune(maxAgeMs: number) {
		await bestEffort(async () => {
			const db = await getDB();
			const cutoff = Date.now() - maxAgeMs;
			const rows = (await db.getAll(STORE)) as OutboxRow[];
			const stale = rows.filter((r) => r.createdAt < cutoff);
			if (stale.length > 0) {
				const tx = db.transaction(STORE, "readwrite");
				for (const row of stale) {
					await tx.store.delete(row.key);
				}
				await tx.done;
			}

			// Notifications whose entry never confirmed (dropped as a stale
			// advance, pruned above) must not fire weeks later out of nowhere.
			const notifRows = (await db.getAll(
				NOTIFICATIONS_STORE,
			)) as NotificationRow[];
			const staleNotifs = notifRows.filter((r) => r.createdAt < cutoff);
			if (staleNotifs.length > 0) {
				const tx = db.transaction(NOTIFICATIONS_STORE, "readwrite");
				for (const row of staleNotifs) {
					await tx.store.delete(row.key);
				}
				await tx.done;
			}
		});
	},
};
