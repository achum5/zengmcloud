import { assert, beforeAll, test } from "vitest";
import connectMeta from "../../db/connectMeta.ts";
import { idb } from "../../db/index.ts";
import {
	makeLeague,
	nextLid,
	removeUnfinishedLeagues,
} from "./unfinishedLeagues.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
	idb.meta = (await connectMeta()) as any;
});

const names = async () =>
	(await indexedDB.databases())
		.map((db) => db.name!)
		.filter((name) => /^league\d+$/.test(name))
		.sort();

const makeDatabase = (lid: number) =>
	new Promise<void>((resolve, reject) => {
		const request = indexedDB.open(`league${lid}`);
		request.onsuccess = () => {
			request.result.close();
			resolve();
		};
		request.onerror = () => {
			reject(request.error!);
		};
	});

const addLeague = async (lid: number) => {
	await makeDatabase(lid);
	await idb.meta.put("leagues", { lid, name: `League ${lid}` } as any);
};

const unfinished = () =>
	idb.meta.get("attributes", "unfinishedLeagues") as Promise<any>;

test("a new league's lid is after every league's, unfinished ones included", () => {
	assert.strictEqual(nextLid(undefined, undefined), 1);
	assert.strictEqual(nextLid(3, undefined), 4);
	assert.strictEqual(nextLid(3, { 5: { lock: "", at: 0 } }), 6);
	assert.strictEqual(nextLid(9, { 5: { lock: "", at: 0 } }), 10);
});

test("a league that fails halfway leaves nothing behind, and the others alone", async () => {
	await addLeague(1);
	let error: any;
	try {
		await makeLeague(async (lid) => {
			assert.strictEqual(lid, 2);
			await makeDatabase(lid);
			throw new Error("cut off");
		});
	} catch (error_) {
		error = error_;
	}
	assert.strictEqual(error.message, "cut off");
	assert.deepEqual(await names(), ["league1"]);
	assert.deepEqual(await unfinished(), {});
});

test("two made at once don't get the same lid", async () => {
	const lids = await Promise.all([
		makeLeague(addLeague),
		makeLeague(addLeague),
	]);
	assert.deepEqual(lids.sort(), [2, 3]);
	assert.deepEqual(await names(), ["league1", "league2", "league3"]);
	assert.deepEqual(await unfinished(), {});
});

test("one the browser died on is removed later, one still being made isn't", async () => {
	await makeDatabase(4);
	await idb.meta.put(
		"attributes",
		{ 4: { lock: "of a page long gone", at: 0 } },
		"unfinishedLeagues",
	);

	await makeLeague(async (lid) => {
		assert.strictEqual(lid, 5);
		await makeDatabase(lid);
		await removeUnfinishedLeagues();
		assert.deepEqual(await names(), [
			"league1",
			"league2",
			"league3",
			"league5",
		]);
		assert.deepEqual(Object.keys(await unfinished()), ["5"]);
		await addLeague(lid);
	});
	assert.deepEqual(await unfinished(), {});
	assert.include(await names(), "league5");
});
