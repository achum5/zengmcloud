import { assert, describe, test } from "vitest";
import { askReady, makeReady, makeWorth, type Worth } from "./makeReady.ts";

// (Each frame's pieces, `left` the frames there are at each.)
const through = (n: number, left: readonly number[], worth: Worth) => {
	const ready = makeReady(Array.from({ length: n }, () => () => {}));
	const each = left.map((frames) => {
		let asked = 0;
		askReady(ready, frames, worth, () => {
			asked += 1;
		});
		return asked;
	});
	return { each, ready };
};
const down = (from: number, to = 1) =>
	Array.from({ length: from - to + 1 }, (_, i) => from - i);

describe("the next play made ready over the whole of this one", () => {
	test("a few pieces a frame, all of them by the cut", () => {
		const { each, ready } = through(400, down(300), makeWorth());
		assert.strictEqual(ready.asked, 400);
		assert.isAtMost(Math.max(...each), 3);
		assert.isAtLeast(Math.min(...each), 1);
	});

	test("an even share of the work, once it has seen how long they take", () => {
		const worth = makeWorth();
		// (The first tenth of them a third of it all.)
		const took = (i: number) => (i < 40 ? 4 : 0.8);
		const { performance } = globalThis;
		const now = performance.now;
		let at = 0;
		performance.now = () => at;
		const played = () => {
			const ready = makeReady(
				Array.from({ length: 400 }, (_, i) => () => {
					at += took(i);
				}),
			);
			return down(300).map((frames) => {
				const from = at;
				askReady(ready, frames, worth, (piece) => {
					piece();
				});
				return at - from;
			});
		};
		try {
			const first = played();
			const early = (ms: number[]) =>
				ms.slice(0, 30).reduce((a, b) => a + b, 0);
			for (let i = 0; i < 6; i++) {
				played();
			}
			const then = played();
			const all = then.reduce((a, b) => a + b, 0);
			// (A tenth of the frames.)
			assert.isAbove(early(first) / all, 0.3);
			assert.isBelow(early(then) / all, 0.14);
			assert.isAtMost(Math.max(...then), 5);
		} finally {
			performance.now = now;
		}
	});

	test("the frames far slower all at once: more in each from there on, not all of it at once", () => {
		const { each, ready } = through(
			400,
			[...down(300, 201), ...down(70)],
			makeWorth(),
		);
		assert.strictEqual(ready.asked, 400);
		assert.isAtMost(Math.max(...each), 5);
	});

	test("held on it, or nothing else on: all the rest at once", () => {
		for (const now of [1, Infinity]) {
			const { each } = through(400, [300, 299, now], makeWorth());
			assert.strictEqual(each[0]! + each[1]! + each[2]!, 400);
			assert.isAbove(each[2]!, 390);
		}
	});
});
