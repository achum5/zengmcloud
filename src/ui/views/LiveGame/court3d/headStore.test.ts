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

	test("what makes heads named in the script: kept through a change to anything else in it", async () => {
		const by = "0123456789abcdef";
		served(`"heads made by ${by}."; count memory one way`);
		const a = await fresh();
		const one = (await a.headPlace(ask(1)))!;
		served(`"heads made by ${by}."; count memory another way`);
		const b = await fresh();
		const same = (await b.headPlace(ask(1)))!;
		assert.strictEqual(same.id, one.id);
		served(`"heads made by ${by.replace("0", "f")}."; count memory`);
		const c = await fresh();
		const other = (await c.headPlace(ask(1)))!;
		assert.notEqual(other.id, one.id);
		for (const { db } of [one, same, other]) {
			db.close();
		}
	});

	test("a cast kept by itself: read back, no head with it", async () => {
		served("make heads, one way");
		const s = await fresh();
		const at = (await s.headPlace(ask(1)))!;
		const cast = {
			points: new Int16Array([1, 2]),
			pic: new Uint8Array([3, 4]),
			reach: 9,
		};
		s.storeCast(at, { ...head(1), reach: 3, cast }, 100);
		await settle();
		assert.deepEqual((await s.storedCast(at))!.cast, cast);
		assert.isUndefined(await s.storedHead(at));
		assert.isFalse(await s.headKept(at));
		s.storeHead(at, head(1), 100);
		await settle();
		assert.isTrue(await s.headKept(at));
		at.db.close();
	});

	test("a whole game's casts asked for at once: read in one go, each man his own", async () => {
		served("make heads, one way");
		const s = await fresh();
		const places = await Promise.all(
			[1, 2, 3, 4].map(async (n) => (await s.headPlace(ask(n)))!),
		);
		for (const n of [1, 2, 4]) {
			const cast = {
				points: new Int16Array([n]),
				pic: new Uint8Array([n]),
				reach: n,
			};
			s.storeCast(places[n - 1]!, { ...head(n), cast }, 100);
		}
		await settle();
		const db = places[0]!.db;
		const reads = vi.spyOn(db, "transaction");
		const back = await Promise.all(places.map((at) => s.storedCast(at)));
		assert.deepEqual(
			back.map((d) => d?.cast?.reach),
			[1, 2, undefined, 4],
		);
		assert.strictEqual(reads.mock.calls.length, 1);
		assert.isTrue(await s.castKept(places[0]!));
		assert.isFalse(await s.castKept(places[2]!));
		db.close();
	});

	test("a head made small: its cast read back by itself, without the rest of it", async () => {
		served("make heads, one way");
		const s = await fresh();
		const at = (await s.headPlace(ask(1)))!;
		const cast = {
			points: new Int16Array([1, 2, 3, 4]),
			pic: new Uint8Array([5, 6, 7, 8]),
			reach: 9,
		};
		s.storeHead(at, { ...head(1), reach: 3, first: 2, cast }, 100);
		await settle();
		const back = await s.storedCast(at);
		assert.deepEqual(back!.cast, cast);
		assert.strictEqual(back!.pic.data.length, 0);
		assert.strictEqual(back!.reach, 9);
		// (And all of it, for once he is close.)
		const whole = await s.storedHead(at);
		assert.strictEqual(whole!.pic.data.length, 8);
		assert.deepEqual(whole!.cast, cast);
		// (None of a head made whole.)
		const other = (await s.headPlace(ask(2)))!;
		s.storeHead(other, head(2), 100);
		await settle();
		assert.isUndefined(await s.storedCast(other));
		at.db.close();
	});

	test("heads kept before there were casts: still there", async () => {
		await new Promise<void>((resolve) => {
			const req = indexedDB.open("court3dHeads", 1);
			req.onupgradeneeded = () => {
				req.result.createObjectStore("heads");
				req.result.createObjectStore("rows", { keyPath: "id" });
			};
			req.onsuccess = () => {
				req.result.close();
				resolve();
			};
		});
		served("make heads, one way");
		const s = await fresh();
		const at = (await s.headPlace(ask(1)))!;
		s.storeHead(at, head(1), 100);
		await settle();
		assert.isDefined(await s.storedHead(at));
		at.db.close();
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
