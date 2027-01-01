import { deleteDB, openDB, type IDBPDatabase } from "@dumbmatter/idb";
import { LEAGUE_DATABASE_VERSION } from "../../common/constants.ts";
import { isWhole } from "../../common/packedRow/packRow.ts";
import { isStoredPacked } from "../../common/packedRow/storedRow.ts";
import { local } from "../util/index.ts";
import type Cache from "./Cache.ts";
import type { LeagueDB, LeagueDBStoreNames } from "./connectLeague.ts";
import { openLeague } from "./connectLeague.ts";
import {
	aboutDatabase,
	firstName,
	noteDatabase,
	otherName,
} from "./leagueDatabase.ts";
import {
	connectionOf,
	isPackedStore,
	PACKED_STORES,
	type PackedStore,
} from "./packedStores.ts";

// A LEAGUE MOVES TO A NEW DATABASE to give the device back the room that packing
// its old games freed (packAway.ts). Chrome and Firefox do that on their own; in
// Safari a database never gets smaller again, whatever is taken out of it.
//
// It's copied row by row while the league is open and being used, then what was
// written meanwhile is copied again with saving held for that moment, and once
// both have the same rows, the league goes on in the new one. Until then the old
// one is the league: closed halfway, what there is of the new one is thrown
// away. The old one is deleted when the league has been opened from the new
// one (clearOldDatabase).

type Db = IDBPDatabase<LeagueDB>;

const neverGetsSmaller = () => {
	const agent = globalThis.navigator?.userAgent ?? "";
	return /AppleWebKit/.test(agent) && !/Chrom(e|ium)\//.test(agent);
};

// Room that's worth it: so much, and a fifth of all the game takes here.
const worthIt = async (freed: number) => {
	if (freed < 100 * 1024 * 1024 || !neverGetsSmaller()) {
		return false;
	}
	const { usage = 0 } =
		(await globalThis.navigator.storage?.estimate?.().catch(() => {})) ?? {};
	return freed > usage / 5;
};

const FIRST_BATCH_ROWS = 20;
const MOST_ROWS = 1000;
const BATCH_MS = 60;

const copyRows = async (
	from: Db,
	to: Db,
	store: LeagueDBStoreNames,
	goOn: () => void | Promise<void>,
) => {
	let range: IDBKeyRange | undefined;
	let count = FIRST_BATCH_ROWS;
	while (true) {
		await goOn();
		const start = performance.now();
		const tx = from.transaction(store);
		const [keys, rows] = await Promise.all([
			tx.store.getAllKeys(range, count),
			tx.store.getAll(range, count),
		]);
		if (keys.length === 0) {
			return;
		}
		await putRows(to, store, rows);
		if (keys.length < count) {
			return;
		}
		range = IDBKeyRange.lowerBound(keys.at(-1), true);
		const took = Math.max(1, performance.now() - start);
		count = Math.max(
			1,
			Math.min(MOST_ROWS, count * 4, Math.round((count * BATCH_MS) / took)),
		);
	}
};

const putRows = async (to: Db, store: LeagueDBStoreNames, rows: any[]) => {
	const tx = to.transaction(store, "readwrite", { durability: "relaxed" });
	const { done } = tx;
	done.catch(() => {});
	for (const row of rows) {
		if (isStoredPacked(row) && !isWhole(row.packedRow)) {
			throw new Error("A packed row is damaged");
		}
		tx.store.put(row).catch(() => {});
	}
	await done;
};

const sameKeys = async (from: Db, to: Db) => {
	for (const store of [...from.objectStoreNames] as LeagueDBStoreNames[]) {
		const [a, b] = (await Promise.all([
			from.getAllKeys(store),
			to.getAllKeys(store),
		])) as unknown[][];
		if (a!.length !== b!.length || a!.some((key, i) => key !== b![i])) {
			return false;
		}
	}
	return true;
};

const under = new Set<number>();

export const moveLeague = async ({
	cache,
	league,
	freed,
	needed,
}: {
	cache: Cache;
	league: Db;
	freed: number;
	needed?: boolean;
}): Promise<boolean> => {
	const connection = connectionOf(league);
	const { lid, db: from } = connection;
	if (under.has(lid)) {
		return false;
	}
	under.add(lid);
	if (!(needed ?? (await worthIt(freed)))) {
		under.delete(lid);
		return false;
	}

	const rowsAgain = new Map<PackedStore, Set<number>>(
		PACKED_STORES.map((store) => [store, new Set()]),
	);
	const storesAgain = new Set<string>();
	let writes = 0;
	connection.onWrite = (stores) => {
		writes += 1;
		for (const store of stores) {
			if (!isPackedStore(store)) {
				storesAgain.add(store);
			}
		}
	};
	connection.onRow = (store, gid) => {
		if (gid === undefined) {
			storesAgain.add(store);
		} else {
			rowsAgain.get(store)!.add(gid);
		}
	};
	const goOn = () => {
		if (connection.db !== from || cache._stopAutoFlush) {
			throw new Error("The league was closed");
		}
	};
	// (A 3D game goes first.)
	const goOnInPeace = async () => {
		goOn();
		while (Date.now() < local.courtUpUntil) {
			await new Promise<void>((resolve) => {
				setTimeout(resolve, 1000);
			});
			goOn();
		}
	};

	const name = otherName(lid, from.name);
	let to: Db | undefined;
	let moved = false;
	try {
		// (What another try left.)
		await deleteDB(name);
		to = await openLeague(lid, true, name);
		const stores = [...from.objectStoreNames] as LeagueDBStoreNames[];
		if (String(stores) !== String([...to.objectStoreNames])) {
			throw new Error("The databases have different stores");
		}
		for (const store of stores) {
			await copyRows(from, to, store, goOnInPeace);
		}

		moved = await cache.whileNotSaving(async () => {
			const writesBefore = writes;
			for (const store of storesAgain) {
				await to!.clear(store as LeagueDBStoreNames);
				await copyRows(from, to!, store as LeagueDBStoreNames, goOn);
			}
			for (const [store, gids] of rowsAgain) {
				for (const gid of gids) {
					const row = await from.get(store, gid);
					await (row ? putRows(to!, store, [row]) : to!.delete(store, gid));
				}
			}
			if (!(await sameKeys(from, to!))) {
				throw new Error("The databases have different rows");
			}
			// (On disk, before anything goes by it.)
			const row = await from.get("gameAttributes", "season");
			const last = to!.transaction("gameAttributes", "readwrite", {
				durability: "strict",
			});
			await last.store.put(row!);
			await last.done;
			to!.close();
			to = await openLeague(lid, false, name);

			goOn();
			if (writes !== writesBefore) {
				throw new Error("The league was written to");
			}
			await noteDatabase(lid, { name, old: from.name, freed: 0 });
			if (writes !== writesBefore || connection.db !== from) {
				await noteDatabase(lid, { name: from.name, old: undefined, freed });
				throw new Error("The league was written to");
			}
			connection.db = to!;
			return true;
		});
		from.close();
		return true;
	} finally {
		connection.onWrite = undefined;
		connection.onRow = undefined;
		under.delete(lid);
		if (!moved) {
			to?.close();
			await deleteDB(name).catch(() => {});
		}
	}
};

// The database a league has moved out of, once it has been opened from the one
// it moved to.
export const clearOldDatabase = async (lid: number) => {
	const { old } = await aboutDatabase(lid);
	if (old === undefined) {
		return;
	}
	await deleteDB(old);
	if (old === firstName(lid)) {
		// A game from before leagues moved looks for the league here, and would
		// make an empty one if there were nothing: with this it says that it's
		// too old.
		(await openDB(old, LEAGUE_DATABASE_VERSION)).close();
	}
	await noteDatabase(lid, { old: undefined });
};
