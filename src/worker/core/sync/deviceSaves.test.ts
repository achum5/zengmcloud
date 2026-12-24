import { assert, beforeAll, test } from "vitest";
import { deviceSaves } from "./deviceSaves.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);

beforeAll(async () => {
	await importNode("fake-indexeddb/auto");
});

const add = (lid: number, at: number, season?: number) =>
	deviceSaves.add(
		{ lid, at, text: `at ${at}`, season, name: "Friends", userTid: 3 },
		[new Uint8Array([at])],
	);
const kept = async (lid: number) =>
	(await deviceSaves.of(lid)).map(({ at }) => at);

test("a device keeps the last few days and the last few season ends", async () => {
	await add(1, 1, 2026);
	for (const at of [2, 3, 4, 5]) {
		await add(1, at);
	}
	await add(2, 6);
	assert.deepEqual(await kept(1), [5, 4, 3, 1]);
	for (const at of [7, 8, 9]) {
		await add(1, at, 2020 + at);
	}
	assert.deepEqual(await kept(1), [9, 8, 7, 5, 4, 3]);
	assert.deepEqual(await kept(2), [6]);
	assert.isUndefined(await deviceSaves.get("1/2"));
	const { save, pieces } = (await deviceSaves.get("1/9"))!;
	assert.strictEqual(save.season, 2029);
	assert.deepEqual([...pieces[0]!], [9]);
});

test("they go with the league, and only with it", async () => {
	await deviceSaves.move(1, 5);
	assert.deepEqual(await kept(1), []);
	assert.deepEqual(await kept(5), [9, 8, 7, 5, 4, 3]);
	await deviceSaves.move(5, undefined);
	assert.deepEqual(await kept(5), []);
	assert.isUndefined(await deviceSaves.get("1/9"));
	assert.deepEqual(await kept(2), [6]);
});
