import { expect, test } from "vitest";
import { atBends, bringWay } from "./bringWay.ts";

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

test("a way is walked by its bends, and never far from it", () => {
	const straight = [5, 10, 15, 20].map((x) => ({ x, y: 10 }));
	expect(atBends({ x: 0, y: 10 }, straight)).toEqual([{ x: 20, y: 10 }]);
	expect(atBends({ x: 0, y: 10 }, straight, straight[1])).toEqual([
		{ x: 10, y: 10 },
		{ x: 20, y: 10 },
	]);
	const bent = [5, 10, 15, 20, 25, 30].map((x) => ({ x, y: (x * x) / 60 }));
	const on = atBends({ x: 0, y: 0 }, bent);
	expect(on.length).toBeGreaterThan(1);
	expect(on.length).toBeLessThan(bent.length + 1);
	expect(on.at(-1)).toEqual(bent.at(-1));
	for (const W of bent) {
		const i = on.findIndex((p) => p.x >= W.x);
		const a = i > 0 ? on[i - 1]! : { x: 0, y: 0 };
		const b = on[i]!;
		const y = a.y + ((b.y - a.y) * (W.x - a.x)) / (b.x - a.x);
		expect(Math.abs(y - W.y)).toBeLessThan(0.5);
	}
});
