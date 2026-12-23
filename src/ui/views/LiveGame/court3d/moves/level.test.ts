import { assert, test } from "vitest";
import { levelOf, paceLean, setLean } from "./level.ts";

const even = (pace: number) => levelOf(pace, pace, 1, 0, 0, 0);

test("a man walking somewhere is up taller than standing, running or side on", () => {
	for (const pace of [4, 5, 6]) {
		assert.isAbove(even(pace), even(0) + 0.3);
		assert.isAbove(even(pace), even(9) + 0.2);
		assert.isAbove(even(pace), levelOf(pace, pace, 0, 0, 0, 0) + 0.3);
	}
	assert.isBelow(even(18), even(10) - 0.15);
});

test("the harder he is pushed, whichever way, the further down he is", () => {
	for (const pace of [3, 5, 8, 11]) {
		for (const way of [0, 1, 2]) {
			const at = (push: number) => {
				const by: [number, number, number] = [0, 0, 0];
				by[way] = push;
				return levelOf(pace, pace + 2, 1, ...by);
			};
			assert.isBelow(at(8), at(4) - 0.05);
			assert.isBelow(at(12), at(8) - 0.05);
			// (No further than men were pushed.)
			assert.isAbove(at(60), -2);
			assert.strictEqual(at(60), at(40));
		}
	}
});

test("nothing of it jumps, pace by pace and push by push", () => {
	for (const ahead of [-1, 0, 1]) {
		for (let push = 0; push < 20; push += 2) {
			for (let pace = 0; pace < 24; pace += 0.1) {
				const at = levelOf(pace, pace, ahead, push, 0, 0);
				const by = levelOf(pace + 0.1, pace + 0.1, ahead, push, 0, 0) - at;
				assert.isBelow(Math.abs(by), 0.06);
				const harder = levelOf(pace, pace, ahead, push + 0.1, 0, 0) - at;
				assert.isBelow(Math.abs(harder), 0.06);
			}
		}
	}
});

test("a walker's chest is up over him, a runner's on ahead", () => {
	assert.strictEqual(paceLean(1, 1), 0);
	assert.isBelow(paceLean(5, 1), -2);
	assert.isAbove(paceLean(13, 1), 2);
	// (Backing off, neither.)
	assert.strictEqual(paceLean(15, -1), 0);
});

test("setting off from slow he throws his chest down, going already he doesn't", () => {
	assert.isAbove(setLean(8, 12, 1), 4);
	assert.strictEqual(setLean(8, 12, 0), 0);
	assert.strictEqual(setLean(8, 3, 1), 0);
	assert.strictEqual(setLean(0, 12, 1), 0);
	assert.isAbove(setLean(8, 12, 0.3), setLean(8, 12, 0.1));
});
