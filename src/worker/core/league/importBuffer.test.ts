import { openDB, type IDBPDatabase } from "@dumbmatter/idb";
import { afterEach, assert, beforeAll, beforeEach, test } from "vitest";
import type { LeagueDB } from "../../db/connectLeague.ts";
import { ImportBuffer } from "./importBuffer.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
});

let name = "";
let connections: IDBPDatabase<LeagueDB>[] = [];

const connect = async () => {
	const db = (await openDB(name, 1, {
		upgrade(db) {
			db.createObjectStore("games", { keyPath: "gid" });
			db.createObjectStore("teamStats", {
				keyPath: "rid",
				autoIncrement: true,
			}).createIndex("once", "once", { unique: true });
		},
	})) as unknown as IDBPDatabase<LeagueDB>;
	connections.push(db);
	return db;
};

const saved = async (store: "games" | "teamStats"): Promise<any[]> => {
	const db = await connect();
	return db.getAll(store);
};

beforeEach(() => {
	name = crypto.randomUUID();
	connections = [];
});

afterEach(() => {
	for (const db of connections) {
		db.close();
	}
});

test("saves every row, however many batches it takes", async () => {
	const buffer = new ImportBuffer(connect);
	for (let gid = 0; gid < 100; gid++) {
		await buffer.add("games", { gid }, 1024 * 1024);
	}
	await buffer.finalize();
	await buffer.close();
	assert.strictEqual((await saved("games")).length, 100);
	// (One connection for all of them, and the one that just read them.)
	assert.strictEqual(connections.length, 2);
});

test("rows without a key get the ones IndexedDB would give", async () => {
	const buffer = new ImportBuffer(connect);
	for (const row of [{}, { rid: 7 }, {}, { rid: 3 }, {}]) {
		await buffer.add("teamStats", row);
	}
	await buffer.finalize();
	await buffer.close();
	assert.deepEqual(
		(await saved("teamStats")).map((row) => row.rid),
		[1, 3, 7, 8, 9],
	);
});

test("a connection lost midway is opened again, and no row is lost or doubled", async () => {
	const buffer = new ImportBuffer(connect);
	for (let i = 0; i < 30; i++) {
		if (i === 10 || i === 20) {
			connections.at(-1)!.close();
		}
		await buffer.add("teamStats", { i }, 2 * 1024 * 1024);
	}
	await buffer.finalize();
	await buffer.close();
	assert.isAbove(connections.length, 1);
	assert.deepEqual(
		(await saved("teamStats")).map((row) => row.i),
		Array.from({ length: 30 }, (_, i) => i),
	);
});

test("a transaction the browser aborts is made again", async () => {
	let aborts = 2;
	const buffer = new ImportBuffer(async () => {
		const db = await connect();
		return {
			close: () => {
				db.close();
			},
			transaction: (...args: Parameters<typeof db.transaction>) => {
				const tx = db.transaction(...args);
				if (aborts > 0) {
					aborts -= 1;
					queueMicrotask(() => {
						tx.abort();
					});
				}
				return tx;
			},
		} as any;
	});
	await buffer.add("games", { gid: 1 });
	await buffer.finalize();
	await buffer.close();
	assert.strictEqual(aborts, 0);
	assert.deepEqual(await saved("games"), [{ gid: 1 }]);
});

test("a full device is said in plain words, at once", async () => {
	let tries = 0;
	const buffer = new ImportBuffer(async () => {
		tries += 1;
		throw new DOMException("Quota exceeded", "QuotaExceededError");
	});
	let error: any;
	try {
		await buffer.add("games", { gid: 1 });
		await buffer.finalize();
	} catch (error_) {
		error = error_;
	}
	await buffer.close();
	assert.include(error.message, "not enough room left on this device");
	assert.strictEqual(tries, 1);
});

test("the row that can't be saved is what the error says", async () => {
	const buffer = new ImportBuffer(connect);
	await buffer.add("teamStats", { once: 1 });
	await buffer.add("teamStats", { once: 1 });
	let error: any;
	try {
		await buffer.finalize();
	} catch (error_) {
		error = error_;
	}
	await buffer.close();
	assert.strictEqual(error.name, "ConstraintError");
	assert.deepEqual(await saved("teamStats"), []);
});
