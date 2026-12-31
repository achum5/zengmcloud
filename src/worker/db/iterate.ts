import type {
	IDBPObjectStore,
	IDBPIndex,
	StoreNames,
	StoreValue,
	IndexNames,
	StoreKey,
} from "@dumbmatter/idb";
import type { LeagueDB } from "./connectLeague.ts";

// This should never be used! It's just left here for worker console backwards compatibility.
// Instead, use async iterators https://github.com/jakearchibald/idb#idbcursor-enhancements
const iterate = async <StoreName extends StoreNames<LeagueDB>>(
	store:
		| IDBPObjectStore<
				LeagueDB,
				ArrayLike<StoreNames<LeagueDB>>,
				StoreName,
				IDBTransactionMode
		  >
		| IDBPIndex<
				LeagueDB,
				ArrayLike<StoreNames<LeagueDB>>,
				StoreName,
				IndexNames<LeagueDB, StoreName>,
				IDBTransactionMode
		  >,
	key: StoreKey<LeagueDB, StoreName> | IDBKeyRange | undefined,
	direction: "next" | "nextunique" | "prev" | "prevunique" = "next",
	callback: (
		value: StoreValue<LeagueDB, StoreName>,
		shortCircuit: () => void,
	) => StoreValue<LeagueDB, StoreName> | void,
) => {
	let shortCircuit = false;
	let cursor = await store.openCursor(key as any, direction);
	while (cursor && !shortCircuit) {
		const callbackResult = callback(cursor.value, () => {
			shortCircuit = true;
		});

		// Only update if return value is not undefined
		if (callbackResult !== undefined) {
			void (cursor as any).update(callbackResult);
		}

		if (!shortCircuit) {
			cursor = await cursor.continue();
		}
	}
};

export default iterate;
