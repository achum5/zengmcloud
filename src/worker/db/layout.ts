import { openDB, type IDBPDatabase } from "@dumbmatter/idb";

// A league's database as it is laid out: which version of the game's, and its
// stores. A copy of a league kept for later says so of its own, and is opened
// as that first, so that the game's upgrade steps find what they expect
// (connectLeague.ts).
export type Layout = {
	db: number;
	stores: {
		name: string;
		keyPath: string | string[] | null;
		autoIncrement: boolean;
		indexes: {
			name: string;
			keyPath: string | string[];
			unique: boolean;
			multiEntry: boolean;
		}[];
	}[];
};

export const layoutOf = (db: IDBPDatabase<any>): Layout => ({
	db: db.version,
	stores: ([...db.objectStoreNames] as string[]).map((name) => {
		const store = db.transaction(name).store;
		return {
			name,
			keyPath: store.keyPath,
			autoIncrement: store.autoIncrement,
			indexes: ([...store.indexNames] as string[]).map((index) => {
				const { name, keyPath, unique, multiEntry } = store.index(index);
				return { name, keyPath, unique, multiEntry };
			}),
		};
	}),
});

export const layOut = (
	lid: number,
	{ db, stores }: Layout,
): Promise<IDBPDatabase<any>> =>
	openDB(`league${lid}`, db, {
		upgrade(database) {
			for (const { name, keyPath, autoIncrement, indexes } of stores) {
				const store = database.createObjectStore(name, {
					keyPath,
					autoIncrement,
				});
				for (const { name, keyPath, ...options } of indexes) {
					store.createIndex(name, keyPath, options);
				}
			}
		},
	});
