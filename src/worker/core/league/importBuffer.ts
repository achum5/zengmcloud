import { unwrap, type IDBPDatabase } from "@dumbmatter/idb";
import type { LeagueDB, LeagueDBStoreNames } from "../../db/connectLeague.ts";
import { asKept, isPackedStore, rowsAsKept } from "../../db/packedStores.ts";
import { isStoredPacked } from "../../../common/packedRow/storedRow.ts";
import { isStorageFullError } from "../../../common/storageRoom.ts";
import { importError } from "./importError.ts";

const MAX_BUFFER_WEIGHT = 10000;

// How much of a file is held at once: what is being saved, and as much again
// being read meanwhile. (As objects it takes some five times this.)
const MAX_BUFFER_BYTES = 6 * 1024 * 1024;
const WEIGHT_PER_BYTE = MAX_BUFFER_WEIGHT / MAX_BUFFER_BYTES;

// Roughly how much memory one buffered row costs, in units of "a typical small
// record" (a player, a game, an event), for rows that didn't come from a file
// (a file's rows know their own size).
//
// A saved replay is one whole game's play-by-play, so 10,000 of them is
// gigabytes. (A packed one is only as big as it is.)
export const importRowWeight = (
	store: LeagueDBStoreNames,
	value: any,
): number => {
	if (isStoredPacked(value)) {
		return Math.max(1, value.packedRow.length * WEIGHT_PER_BYTE);
	}
	if (store === "liveGamePlayByPlay") {
		// One weight unit per play-by-play event. A conservative default when the
		// shape is unexpected: assume it's big, because for this store it is.
		const events = value?.playByPlay;
		return Array.isArray(events) && events.length > 0 ? events.length : 1000;
	}
	return 1;
};

// A write the browser cut off is made again, a few times, further and further
// apart: an iPhone put away for a moment aborts what is being saved, and can
// drop the connection to the database altogether.
const RETRY_DELAYS = [50, 250, 1000, 3000, 8000];

// The same row would fail the same way again.
const HOPELESS_ERRORS = new Set([
	"ConstraintError",
	"DataCloneError",
	"DataError",
]);

const sleep = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

type Row = [LeagueDBStoreNames, any];

// Saves an imported league's rows to its database, a few MB at a time.
export class ImportBuffer {
	private db: IDBPDatabase<LeagueDB> | undefined;
	private connect: () => Promise<IDBPDatabase<LeagueDB>>;
	private weight = 0;
	private rows: Row[] = [];
	private saving: Promise<void> | undefined;
	private nextKeys = new Map<LeagueDBStoreNames, number>();

	constructor(connect: () => Promise<IDBPDatabase<LeagueDB>>) {
		this.connect = connect;
	}

	// bytes: the size of the row in the file, if it's from one
	async add(store: LeagueDBStoreNames, value: any, bytes?: number) {
		// (Packed before it waits to be saved, which it then does in little room.)
		const kept = isPackedStore(store)
			? await this.tryAgain(async () => {
					this.db ??= await this.connect();
					return asKept(this.db, store, value);
				})
			: value;
		this.rows.push([store, kept]);
		this.weight +=
			bytes === undefined || kept !== value
				? importRowWeight(store, kept)
				: Math.max(1, bytes * WEIGHT_PER_BYTE);

		if (this.weight >= MAX_BUFFER_WEIGHT) {
			await this.flush();
		}
	}

	// The key IndexedDB would give a row without one, given here: when the
	// connection is lost as a transaction ends, nothing says if its rows were
	// saved, and this way saving them again can't add them twice.
	private giveKey(
		store: LeagueDBStoreNames,
		{ autoIncrement, keyPath }: IDBObjectStore,
		value: any,
	) {
		if (!autoIncrement || typeof keyPath !== "string") {
			return;
		}
		const next = this.nextKeys.get(store) ?? 1;
		value[keyPath] ??= next;
		const key = value[keyPath];
		if (typeof key === "number" && key >= next) {
			this.nextKeys.set(store, Math.floor(key) + 1);
		}
	}

	private async put(rows: Row[]) {
		this.db ??= await this.connect();
		const transaction = rowsAsKept(this.db).transaction(
			Array.from(new Set(rows.map((row) => row[0]))),
			"readwrite",
			// Nothing is lost if the power goes: a league half imported is thrown
			// away anyway
			{ durability: "relaxed" },
		);
		const { done } = transaction;
		done.catch(() => {});
		// The first row that couldn't be saved says why (a full device, say). The
		// transaction itself can say only that it was aborted.
		let reason: unknown;
		transaction.addEventListener("error", (event) => {
			reason ??= (event.target as IDBRequest).error;
		});
		const stores = new Map<LeagueDBStoreNames, IDBObjectStore>();
		try {
			for (const [store, value] of rows) {
				let objectStore = stores.get(store);
				if (!objectStore) {
					// (Not idb's, which makes a promise for each row. An error is the
					// transaction's too.)
					objectStore = unwrap(transaction.objectStore(store));
					stores.set(store, objectStore);
				}
				this.giveKey(store, objectStore, value);
				objectStore.put(value);
			}
		} catch (error) {
			try {
				transaction.abort();
			} catch {}
			throw error;
		}
		try {
			await done;
		} catch (error) {
			throw reason ?? error;
		}
	}

	private async tryAgain<T>(run: () => Promise<T>): Promise<T> {
		for (let tries = 0; ; tries++) {
			try {
				return await run();
			} catch (error) {
				const delay = RETRY_DELAYS[tries];
				if (
					delay === undefined ||
					isStorageFullError(error) ||
					HOPELESS_ERRORS.has((error as any)?.name)
				) {
					throw await importError(error);
				}
				console.log("Saving imported rows was cut off, trying again", error);
				await sleep(delay);

				// The connection may be the thing that's gone, and nothing says so
				this.disconnect();
			}
		}
	}

	private disconnect() {
		this.db?.close();
		this.db = undefined;
	}

	async flush() {
		// This doesn't wait for the rows to be saved before the buffer fills
		// again, only for the ones before them
		await this.saving;

		if (this.rows.length > 0) {
			const rows = this.rows;
			this.rows = [];
			this.weight = 0;
			this.saving = this.tryAgain(() => this.put(rows));
			// (Whoever waits for it next gets the error.)
			this.saving.catch(() => {});
		}
	}

	async finalize() {
		await this.flush();
		await this.saving;
		this.saving = undefined;
	}

	async close() {
		await this.saving?.catch(() => {});
		this.disconnect();
	}
}
