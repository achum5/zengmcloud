import type { IDBPDatabase } from "@dumbmatter/idb";
import {
	isStoredPacked,
	namesKept,
	packStored,
} from "../../common/packedRow/storedRow.ts";
import type { LeagueDB } from "./connectLeague.ts";
import { openFolded } from "./foldedRows.ts";

// THE STORES KEPT PACKED (common/packedRow): saved replays and the box scores
// of seasons over, nearly all of a league's size. Everything that reads or
// writes a league goes through its connection, and that is where they are
// packed and opened: the rest of the game only ever sees the rows themselves
// (their long lists read when first asked for, foldedRows.ts).
//
// A replay is packed soon after it is saved, a box score once its season is
// over (packAway.ts), so that nothing about the season being played gets
// slower.
export const PACKED_STORES = ["games", "liveGamePlayByPlay"] as const;
export type PackedStore = (typeof PACKED_STORES)[number];

export const isPackedStore = (store: string): store is PackedStore =>
	(PACKED_STORES as readonly string[]).includes(store);

type Db = IDBPDatabase<LeagueDB>;

type Connection = {
	lid: number;
	// The connection itself: another one, once the league has moved to another
	// database (moveLeague.ts).
	db: Db;
	// Box scores of seasons before this one are packed when they are written.
	packBefore: number;
	names: Partial<Record<PackedStore, string[]>>;
	// Not on a league's server, which has it in memory for a moment and writes
	// it out whole: what is packed in it stays so, and nothing else is.
	packs: boolean;
	// Replays saved as they are, to be packed when nothing is going on: a day's
	// take longer to pack than to play. Without anybody to do that (undefined),
	// and with more than a season's waiting, they're packed as they're saved.
	waiting?: Set<number>;
	// Told of every store about to be written to, and of rows of the packed
	// ones that were (undefined: any of them).
	onWrite?: (stores: string[]) => void;
	onRow?: (store: PackedStore, gid: number | undefined) => void;
};
const connections = new WeakMap<object, Connection>();

export const connectionOf = (db: object): Connection => {
	const connection = connections.get(db);
	if (!connection) {
		throw new Error("Not a league's connection");
	}
	return connection;
};

// The rows as they are kept, for whoever moves them as they are.
export const rowsAsKept = (db: Db): Db => connections.get(db)?.db ?? db;

// A row as this league's database would keep it, made before it's saved.
export const asKept = (db: Db, store: string, row: any) => {
	const connection = connections.get(db);
	return connection && isPackedStore(store)
		? pack(connection, store, row, () =>
				connection.db.transaction(store).objectStore(store),
			)
		: row;
};

const open = (row: any) =>
	isStoredPacked(row) ? openFolded(row.packedRow) : row;
const openAll = (rows: any[]) => rows.map(open);

const pack = (
	connection: Connection,
	store: PackedStore,
	row: any,
	objectStore: () => any,
) => {
	if (
		!connection.packs ||
		// (From another league's store, or a file.)
		isStoredPacked(row) ||
		(store === "games" && !(row.season < connection.packBefore))
	) {
		return row;
	}
	connection.names[store] ??= namesKept(objectStore());
	return packStored(row, connection.names[store]);
};

const MOST_WAITING = 1300;

const packOrWait: typeof pack = (connection, store, row, objectStore) => {
	const { waiting } = connection;
	if (
		store === "liveGamePlayByPlay" &&
		waiting &&
		waiting.size < MOST_WAITING &&
		!isStoredPacked(row)
	) {
		waiting.add(row.gid);
		return row;
	}
	return pack(connection, store, row, objectStore);
};

// The same thing, but for a few things of its own.
const like = <T extends object>(
	target: T,
	own: Record<string | symbol, unknown>,
	now: () => T = () => target,
): T => {
	const methods = new Map<string | symbol, unknown>();
	return new Proxy(target, {
		get(_, key) {
			if (Object.hasOwn(own, key)) {
				const mine = Object.getOwnPropertyDescriptor(own, key)!;
				return mine.get ? mine.get.call(own) : mine.value;
			}
			const value = (now() as any)[key];
			if (typeof value !== "function") {
				return value;
			}
			let method = methods.get(key);
			if (!method) {
				method = (...args: unknown[]) => (now() as any)[key](...args);
				methods.set(key, method);
			}
			return method;
		},
		set(_, key, value) {
			(now() as any)[key] = value;
			return true;
		},
	});
};

const likeCursor = (
	connection: Connection,
	store: PackedStore,
	cursor: any,
): any => {
	if (!cursor) {
		return cursor;
	}
	// (A cursor is one object from its first row to its last.)
	let kept: any;
	let row: any;
	const next =
		(method: string) =>
		async (...args: unknown[]) =>
			(await cursor[method](...args)) ? mine : null;
	const mine = like<any>(cursor, {
		get value() {
			const { value } = cursor;
			if (value !== kept) {
				kept = value;
				row = open(value);
			}
			return row;
		},
		update(value: any) {
			connection.onRow?.(store, cursor.primaryKey);
			return cursor.update(
				packOrWait(
					connection,
					store,
					value,
					() => cursor.source.objectStore ?? cursor.source,
				),
			);
		},
		delete() {
			connection.onRow?.(store, cursor.primaryKey);
			return cursor.delete();
		},
		advance: next("advance"),
		continue: next("continue"),
		continuePrimaryKey: next("continuePrimaryKey"),
	});
	return mine;
};

// What a store and its indexes are both read with.
const reading = (connection: Connection, store: PackedStore, source: any) => {
	const iterate = async function* (...args: unknown[]) {
		let cursor = likeCursor(
			connection,
			store,
			await source.openCursor(...args),
		);
		let next: Promise<any> | undefined;
		while (cursor) {
			const here = cursor;
			// (As idb's: moved on by the loop, or in it, by one of these.)
			const moved =
				(method: string) =>
				(...args: unknown[]) => {
					next = here[method](...args);
				};
			next = undefined;
			yield like<any>(here, {
				advance: moved("advance"),
				continue: moved("continue"),
				continuePrimaryKey: moved("continuePrimaryKey"),
			});
			cursor = await (next ?? here.continue());
		}
	};
	return {
		get: async (...args: unknown[]) => open(await source.get(...args)),
		getAll: async (...args: unknown[]) => openAll(await source.getAll(...args)),
		openCursor: async (...args: unknown[]) =>
			likeCursor(connection, store, await source.openCursor(...args)),
		iterate,
		[Symbol.asyncIterator]: iterate,
	};
};

const likeStore = (connection: Connection, store: PackedStore, source: any) => {
	const write = (method: "add" | "put") => (row: any, key?: unknown) => {
		connection.onRow?.(store, row.gid);
		return source[method](
			packOrWait(connection, store, row, () => source),
			key,
		);
	};
	return like<any>(source, {
		...reading(connection, store, source),
		index: (name: string) => {
			const index = source.index(name);
			return like<any>(index, reading(connection, store, index));
		},
		add: write("add"),
		put: write("put"),
		delete: (query: unknown) => {
			connection.onRow?.(store, typeof query === "number" ? query : undefined);
			return source.delete(query);
		},
		clear: () => {
			connection.onRow?.(store, undefined);
			return source.clear();
		},
	});
};

const likeTransaction = (connection: Connection, tx: any): any => {
	const objectStore = (name: string) =>
		isPackedStore(name)
			? likeStore(connection, name, tx.objectStore(name))
			: tx.objectStore(name);
	return like<any>(tx, {
		objectStore,
		get store() {
			const names: DOMStringList = tx.objectStoreNames;
			return names.length === 1 ? objectStore(names[0]!) : undefined;
		},
	});
};

// The transaction a league's database is upgraded in: it reads and writes the
// rows themselves too.
export const openTransaction = <T extends object>(lid: number, tx: T): T =>
	likeTransaction(
		{
			lid,
			db: undefined as any,
			packBefore: -Infinity,
			names: {},
			packs: true,
		},
		tx,
	);

const WRITES = ["add", "put", "delete", "clear"] as const;

export const openConnection = (
	lid: number,
	db: Db,
	packBefore = -Infinity,
): Db => {
	const connection: Connection = {
		lid,
		db,
		packBefore,
		names: {},
		packs: true,
	};
	const transaction = (
		stores: string | string[],
		mode?: IDBTransactionMode,
		options?: IDBTransactionOptions,
	) => {
		if (mode === "readwrite") {
			connection.onWrite?.([stores].flat());
		}
		const tx = (connection.db as any).transaction(stores, mode, options);
		return [stores].flat().some(isPackedStore)
			? likeTransaction(connection, tx)
			: tx;
	};

	const own: Record<string, unknown> = { transaction };
	for (const [method, opened] of [
		["get", open],
		["getAll", openAll],
		["getFromIndex", open],
		["getAllFromIndex", openAll],
	] as const) {
		own[method] = async (store: string, ...args: unknown[]) => {
			const got = await (connection.db as any)[method](store, ...args);
			return isPackedStore(store) ? opened(got) : got;
		};
	}
	for (const method of WRITES) {
		own[method] = async (store: string, ...args: unknown[]) => {
			const tx = transaction(store, "readwrite");
			const [got] = await Promise.all([tx.store[method](...args), tx.done]);
			return got;
		};
	}

	const mine = like(db, own, () => connection.db);
	connections.set(mine, connection);
	return mine;
};
