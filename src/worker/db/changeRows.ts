import { changeTracker } from "./changeTracker.ts";
import { storeInfos, type Store, type StoreAPI } from "./Cache.ts";
import type { LeagueDB } from "./connectLeague.ts";
import { idb } from "./index.ts";
import { rowsCacheFirst } from "./merged/engine.ts";

type Row<MyStore extends Store> = LeagueDB[MyStore]["value"];

const cacheStore = <MyStore extends Store>(storeName: MyStore) =>
	idb.cache[storeName] as unknown as StoreAPI<
		unknown,
		Row<MyStore>,
		number | string
	>;

// A ROW FROM ANYWHERE IN THE LEAGUE'S HISTORY, CHANGED: `before` as it was read
// (left as it is), `after` a copy with the change made.
//
// Through the cache, like every other write, whether or not the cache holds the
// row. A row written straight to the database is one a shared league never
// hears of: the change tracker is the cache's (changeTracker.ts), so it stayed
// on the device that made it, for good (an award renamed, 12-31).
export const putChanged = async <MyStore extends Store>(
	storeName: MyStore,
	before: Row<MyStore>,
	after: Row<MyStore>,
) => {
	const pk = storeInfos[storeName].pk;
	// (So that it goes up as what changed, not as a whole career.)
	changeTracker.noteRead(storeName, (before as any)[pk], before);
	await cacheStore(storeName).put(after);
};

// Every row of a store, past seasons and retired players included, the cache's
// own where it holds them, read some at a time. `range` is of primary keys (pro
// games come before COLLEGE_GID_MIN).
export async function* everyRow<MyStore extends Store>(
	storeName: MyStore,
	range?: IDBKeyRange,
) {
	const pk = storeInfos[storeName].pk;
	const cached = Object.values<any>(await cacheStore(storeName).getAllByKey());
	const keys = new Set<any>([
		...(await idb.league.getAllKeys(storeName, range)),
		// (Not in the database yet, with Auto Save off or a save still owed.)
		...cached
			.map((row) => row[pk])
			.filter((key) => range === undefined || range.includes(key)),
	]);
	for await (const { value } of rowsCacheFirst(storeName, [...keys])) {
		yield value;
	}
}

// Each of those: `change` gives the row to put in its place, or undefined to
// leave it. Says how many were changed.
export const changeRows = async <MyStore extends Store>(
	storeName: MyStore,
	change: (row: Row<MyStore>) => Row<MyStore> | undefined,
	range?: IDBKeyRange,
) => {
	let changed = 0;
	for await (const before of everyRow(storeName, range)) {
		const after = change(before);
		if (after !== undefined) {
			await putChanged(storeName, before, after);
			changed += 1;
		}
	}
	return changed;
};
