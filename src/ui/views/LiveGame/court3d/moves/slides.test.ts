import { expect, test } from "vitest";
import { footAhead, slideStep, strideOwn } from "./slides.ts";
import { WEIGHTS } from "./weight.ts";

const range = (n: number) => Array.from({ length: n }, (_, i) => i);
const mean = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;

test("a man slides with one foot up ahead of the other, and holds it so", () => {
	const all: number[] = [];
	for (const pid of range(60)) {
		for (const k of range(60)) {
			const at = footAhead(pid, k * 500);
			all.push(Math.abs(at));
			// (Never swapped over all at once.)
			expect(Math.abs(footAhead(pid, k * 500 + 33) - at)).toBeLessThan(0.3);
		}
	}
	all.sort((a, b) => a - b);
	const middle = all[all.length >> 1]!;
	expect(middle).toBeGreaterThan(0.3);
	expect(middle).toBeLessThan(0.6);
	expect(all.at(-1)).toBeLessThanOrEqual(1.3);
});

test("no two strides of a slide alike, none far off", () => {
	const all = range(400).map((k) => strideOwn(7, k * 400));
	expect(mean(all)).toBeCloseTo(1, 1);
	expect(Math.min(...all)).toBeGreaterThanOrEqual(0.7);
	expect(Math.max(...all)).toBeLessThanOrEqual(1.3);
	expect(
		mean(range(399).map((k) => Math.abs(all[k + 1]! - all[k]!))),
	).toBeGreaterThan(0.1);
});

const step = (pace: number, ahead: number, side: number) => {
	const out = new Float32Array(WEIGHTS * 2);
	slideStep(out, 0, pace, ahead, side);
	return [[...out.subarray(0, WEIGHTS)], [...out.subarray(WEIGHTS)]] as const;
};

test("a slide drops onto the foot he leads with and goes off the one that closes", () => {
	for (const pace of [4, 6, 8]) {
		const [rise] = step(pace, 0, 1);
		expect(rise[0]).toBeLessThan(rise.at(-1)!);
		const [, go] = step(pace, 0, -1);
		expect(go.at(-1)).toBeGreaterThan(go[WEIGHTS >> 1]!);
	}
});

test("nothing of it going ahead or barely going", () => {
	for (const all of [step(6, 1, 0), step(0.8, 0, 1), step(0.8, -1, 0)]) {
		expect([...all[0], ...all[1]].every((x) => x === 0)).toBe(true);
	}
});
