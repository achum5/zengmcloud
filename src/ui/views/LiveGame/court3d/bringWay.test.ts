import { expect, test } from "vitest";
import { bringWay } from "./bringWay.ts";

const DRAWS = Array.from({ length: 200 }, (_, i) => (i + 0.5) / 200);
const LANES = [6, 12, 20, 25, 33, 44];
const spread = (list: number[]) =>
	Math.sqrt(list.reduce((sum, v) => sum + v * v, 0) / list.length);
// How far off the lane he is by `depth`, going at `pace`.
const off = (depth: number, pace: number) =>
	LANES.flatMap((y) => DRAWS.map((u) => bringWay(y, 42, pace, u)(depth) - y));

test("in his lane where he is to be in it, and on in it on average", () => {
	expect(spread(off(42, 11))).toBeCloseTo(0, 6);
	const on = off(34, 11);
	expect(Math.abs(on.reduce((sum, v) => sum + v, 0) / on.length)).toBeLessThan(
		1,
	);
});

test("not in a straight line: as far across as NBA men, on the run less", () => {
	expect(spread(off(34, 11))).toBeGreaterThan(2);
	expect(spread(off(34, 11))).toBeLessThan(4.5);
	expect(spread(off(28, 11))).toBeGreaterThan(4);
	expect(spread(off(30, 16))).toBeLessThan(0.8 * spread(off(30, 6)));
});

test("in the middle at half court, off to a side by 28 ft one time in five", () => {
	const gone = DRAWS.filter(
		(u) => Math.abs(bringWay(25, 42, 9, u)(28) - 25) > 8,
	);
	expect(gone.length / DRAWS.length).toBeGreaterThan(0.2);
	expect(gone.length / DRAWS.length).toBeLessThan(0.55);
});

test("in bounds, wherever he is and however it falls, and never at a jump", () => {
	for (const y of [1, ...LANES, 49]) {
		for (const u of [0, ...DRAWS, 1]) {
			const way = bringWay(y, 38, 10, u);
			let was = way(60);
			for (let d = 60; d >= 20; d -= 0.5) {
				const at = way(d);
				expect(at).toBeGreaterThanOrEqual(1);
				expect(at).toBeLessThanOrEqual(49);
				expect(Math.abs(at - was)).toBeLessThan(2.5);
				was = at;
			}
		}
	}
});
