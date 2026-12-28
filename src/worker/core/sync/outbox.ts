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

// A change queued in pieces (v2/payloadParts.ts) has one entry for each, all
// named for the change. The last piece of its results has the change's own id:
// what the change announces is bound to that.
export const pieceId = (changeId: string, piece: string | number) =>
	`${changeId}~${piece}`;
export const changeIdOf = (entryId: string) => entryId.split("~")[0]!;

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

// Each row's place in the queue, once known: it never changes, and a queue's
// order can then be told from its keys alone - its rows are megabytes each.
const orders = new Map<string, number>();

// Which version an entry's last try went for (types.ts ChangesetEntry.sent),
// in a row of its own: it is written just before every upload, and the entry
// is megabytes. In the entries store under a code of its own, so the queue's
// keys and counts are the entries' alone.
type SentRow = {
	key: string;
	code: string;
	sent: NonNullable<ChangesetEntry["sent"]>;
	createdAt: number;
};
const sentKey = (id: string) => `${id}~sent`;
const sentCode = (code: string) => `${code}~sent`;

const entryOf = (
	row: OutboxRow,
	sentRow: SentRow | undefined,
): Omit<ChangesetEntry, "seq"> =>
	sentRow ? { ...row.entry, sent: sentRow.sent } : row.entry;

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
		await this.addAll(code, [entry]);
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
			const order = nextOrder();
			void tx.store.put({
				key: entry.id,
				code,
				entry,
				createdAt: Date.now(),
				order,
			} satisfies OutboxRow);
			orders.set(entry.id, order);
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
		const [row, sentRow] = (await Promise.all([
			db.get(STORE, id),
			db.get(STORE, sentKey(id)),
		])) as [OutboxRow | undefined, SentRow | undefined];
		return row && entryOf(row, sentRow);
	},

	// Written just before a try at publishing an entry. Not best-effort: a try
	// that isn't on record could go up twice.
	async stampSent(
		code: string,
		id: string,
		sent: NonNullable<ChangesetEntry["sent"]>,
	) {
		const db = await getDB();
		await db.put(STORE, {
			key: sentKey(id),
			code: sentCode(code),
			sent,
			createdAt: Date.now(),
		} satisfies SentRow);
	},

	// What is left of an entry whose first part is up, in its place: a new
	// thing to send, that no try has gone for yet.
	async shorten(entry: Omit<ChangesetEntry, "seq">) {
		const db = await getDB();
		const tx = db.transaction(STORE, "readwrite");
		const row = (await tx.store.get(entry.id)) as OutboxRow | undefined;
		if (row) {
			void tx.store.put({ ...row, entry });
			void tx.store.delete(sentKey(entry.id));
		}
		await tx.done;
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
				const pieceOrder = order + i / pieces.length;
				void tx.store.put({
					key: entry.id,
					code: row.code,
					entry,
					createdAt: row.createdAt,
					order: pieceOrder,
				} satisfies OutboxRow);
				orders.set(entry.id, pieceOrder);
			}
		}
		await tx.done;
	},

	// Mark an entry as confirmed uploaded.
	async remove(id: string) {
		await bestEffort(async () => {
			const db = await getDB();
			const tx = db.transaction(STORE, "readwrite");
			void tx.store.delete(id);
			void tx.store.delete(sentKey(id));
			await tx.done;
			orders.delete(id);
		});
	},

	// All of a room's queue, and what was to be announced with it. An entry is
	// made on top of one copy of the league, the one that was here then, and
	// only fits that one with the room's versions laid under it one by one
	// (v2/moves.ts). On another copy of the league nothing would check it: it
	// would go up as it is, over whatever the room has made of those records
	// since. How many changes that was comes back.
	async clear(code: string): Promise<number> {
		const db = await getDB();
		const tx = db.transaction([STORE, NOTIFICATIONS_STORE], "readwrite");
		const entries = tx.objectStore(STORE);
		const byCode = entries.index("code");
		const ids = (await byCode.getAllKeys(code)) as string[];
		for (const key of [
			...ids,
			...((await byCode.getAllKeys(sentCode(code))) as string[]),
		]) {
			void entries.delete(key);
			orders.delete(key);
		}
		const notifications = tx.objectStore(NOTIFICATIONS_STORE);
		for (const row of (await notifications.getAll()) as NotificationRow[]) {
			if (row.code === code) {
				void notifications.delete(row.key);
			}
		}
		await tx.done;
		return new Set(ids.map(changeIdOf)).size;
	},

	// Everything still pending for a room, in exact enqueue order (i.e. the order
	// they MUST publish in).
	async pending(code: string): Promise<Omit<ChangesetEntry, "seq">[]> {
		const db = await getDB();
		const [rows, sentRows] = (await Promise.all([
			db.getAllFromIndex(STORE, "code", code),
			db.getAllFromIndex(STORE, "code", sentCode(code)),
		])) as [OutboxRow[], SentRow[]];
		rows.sort((a, b) => rowOrder(a) - rowOrder(b));
		const sentRowsByKey = new Map(sentRows.map((row) => [row.key, row]));
		return rows.map((row) => {
			orders.set(row.key, rowOrder(row));
			return entryOf(row, sentRowsByKey.get(sentKey(row.key)));
		});
	},

	// The same entries' ids, in the same order, without reading the entries.
	async pendingIds(code: string): Promise<string[]> {
		const db = await getDB();
		const ids = (await db.getAllKeysFromIndex(STORE, "code", code)) as string[];
		if (ids.some((id) => !orders.has(id))) {
			// Queued by an earlier start of the game: read once, then known.
			return (await this.pending(code)).map((entry) => entry.id);
		}
		return ids.sort((a, b) => orders.get(a)! - orders.get(b)!);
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
