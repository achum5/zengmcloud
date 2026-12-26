import { expect, test } from "vitest";
import { aheadCatch } from "./aheadCatch.ts";

const DRAWS = Array.from({ length: 400 }, (_, i) => (i + 0.5) / 400);
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;
const from = (x: number) => DRAWS.map((u) => aheadCatch(x, u));

test("the farther back it is thrown from, the farther out he catches it", () => {
	const out = [20, 30, 60].map((x) => median(from(x).map((c) => c.out)));
	expect(out[0]).toBeGreaterThan(12);
	expect(out[0]).toBeLessThan(20);
	expect(out[1]).toBeGreaterThan(20);
	expect(out[1]).toBeLessThan(28);
	expect(out[2]).toBeGreaterThan(30);
});

test("out on his side: in the middle of the floor one time in four or five", () => {
	const all = [28, 36, 44, 52].flatMap(from);
	const middle = all.filter((c) => c.wide < 8).length / all.length;
	expect(middle).toBeGreaterThan(0.12);
	expect(middle).toBeLessThan(0.32);
});

test("never farther off the middle than he is out, nor in at a standstill", () => {
	for (const x of [18, 30, 47, 75, 90]) {
		for (const c of from(x)) {
			expect(c.wide).toBeLessThanOrEqual(c.out + 1);
			expect(c.pace).toBeGreaterThanOrEqual(10);
			expect(c.pace).toBeLessThanOrEqual(19);
		}
	}
});

test("to pull up with it, he catches it farther out than where he shoots", () => {
	for (let k = 0; k < 40; k++) {
		expect(aheadCatch(20 + k, (k * 0.137) % 1, 20).out).toBeGreaterThanOrEqual(
			20,
		);
	}
});
