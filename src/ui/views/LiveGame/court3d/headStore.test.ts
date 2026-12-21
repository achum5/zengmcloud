import "fake-indexeddb/auto";
import { afterEach, assert, describe, test, vi } from "vitest";
import type { HeadDeep } from "./headGeo.ts";
import type { HeadAsk } from "./faceLayers.ts";

// The heads worker's code, as the page would fetch it.
const served = (code: string) =>
	vi.stubGlobal(
		"fetch",
		vi.fn(async () => new Response(`${code}\n//# sourceMappingURL=x.map`)),
	);
// (Each test its own module: what makes heads read afresh.)
const fresh = async () => {
	vi.resetModules();
	return await import("./headStore.ts");
};

const ask = (n: number) =>
	({ face: { n }, colors: undefined }) as unknown as HeadAsk;
const head = (n: number): HeadDeep =>
	({
		pic: { w: 2, h: 1, data: new Uint8ClampedArray([n, 1, 2, 3, 4, 5, 6, 7]) },
		bump: { w: 1, h: 1, data: new Uint8Array([n, 2, 3]) },
		meshes: [],
	}) as unknown as HeadDeep;
const settle = () => new Promise((r) => setTimeout(r, 30));

describe("heads kept on the device", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
		indexedDB.deleteDatabase("court3dHeads");
	});

	test("a head kept is read back as it was made, and only for its own ask", async () => {
		served("make heads, one way");
		const s = await fresh();
		const at = await s.headPlace(ask(1));
		assert.isDefined(at);
		assert.isUndefined(await s.storedHead(at!));
		s.storeHead(at!, head(1), 100);
		await settle();
		const back = await s.storedHead((await s.headPlace(ask(1)))!);
		assert.deepEqual(Array.from(back!.pic.data), [1, 1, 2, 3, 4, 5, 6, 7]);
		assert.deepEqual(Array.from(back!.bump.data), [1, 2, 3]);
		assert.isUndefined(await s.storedHead((await s.headPlace(ask(2)))!));
	});

	test("heads made by other code are made again, the old ones let go of", async () => {
		served("make heads, one way");
		const a = await fresh();
		const old = (await a.headPlace(ask(1)))!;
		a.storeHead(old, head(1), 100);
		await settle();
		old.db.close();

		served("make heads, another way");
		const b = await fresh();
		const now = (await b.headPlace(ask(1)))!;
		assert.notEqual(now.id, old.id);
		assert.isUndefined(await b.storedHead(now));
		b.storeHead(now, head(2), 100);
		await settle();
		const ids = await new Promise<unknown[]>((resolve) => {
			const req = now.db.transaction("rows").objectStore("rows").getAllKeys();
			req.onsuccess = () => resolve(req.result);
		});
		assert.deepEqual(ids, [now.id]);
		now.db.close();
	});

	test("nothing kept where what makes heads can't be read", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn(async () => new Response("", { status: 404 })),
		);
		const s = await fresh();
		assert.isUndefined(await s.headPlace(ask(1)));
	});
});
