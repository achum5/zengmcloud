import { afterEach, assert, describe, test } from "vitest";
import { memoryShort, memoryTest, whenMemoryEases } from "./memory.ts";

// THE DEVICE SHORT OF MEMORY (see memory.ts): told by clear-ups through all
// of the page's memory coming close together, and no longer once they stop.
describe("3D: memory short", () => {
	afterEach(() => {
		memoryTest.reset();
	});

	test("a few clear-ups through all of it a minute: not short", () => {
		for (let at = 0; at < 60_000; at += 5000) {
			memoryTest.full(at);
		}
		assert.isFalse(memoryShort());
	});

	test("several a second: short, and what waits on it goes once they stop", () => {
		let went = 0;
		whenMemoryEases(() => {
			went += 1;
		});
		assert.strictEqual(went, 1);
		for (let at = 10_000; at < 11_000; at += 150) {
			memoryTest.full(at);
		}
		assert.isTrue(memoryShort());
		whenMemoryEases(() => {
			went += 1;
		});
		assert.strictEqual(went, 1);
		// (Still coming: still short.)
		memoryTest.full(12_000);
		memoryTest.tick(13_000);
		assert.isTrue(memoryShort());
		// (None for a while: eased.)
		memoryTest.tick(17_000);
		assert.isFalse(memoryShort());
		assert.strictEqual(went, 2);
	});

	test("a heap of its own: many through all of it among quick ones is not short; all of them through all of it is", () => {
		memoryTest.by("share");
		// (A worker's small heap well short of the line: 8 a second through
		// all of it, as many quick ones between - Alex's iPhone, 12-14.)
		for (let at = 0; at < 4000; at += 125) {
			memoryTest.full(at);
			memoryTest.quick(at + 60);
		}
		assert.isFalse(memoryShort());
		// (Past the line: every one through all of it.)
		for (let at = 4000; at < 6000; at += 125) {
			memoryTest.full(at);
		}
		assert.isTrue(memoryShort());
		// (Back under it: quick ones again, most of them.)
		for (let at = 6000; at < 10_000; at += 125) {
			memoryTest.full(at);
			memoryTest.quick(at + 30);
			memoryTest.quick(at + 60);
			memoryTest.quick(at + 90);
		}
		assert.isFalse(memoryShort());
	});
});
