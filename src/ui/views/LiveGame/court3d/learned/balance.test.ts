import { describe, expect, test } from "vitest";
import { sideOf, sidesLean, sidesWorth } from "./balance.ts";

describe("both sides of the floor kept", () => {
	test("the fourth man on a side with nobody across goes the other way", () => {
		// (Three mates on the left with him, one in the middle.)
		const worth = sidesWorth([3, 1, 0]);
		expect(worth[2]).toBeGreaterThan(worth[0]);
		expect(sidesLean(10, worth)).toBeGreaterThan(0);
		// (And the other way round the other way.)
		expect(sidesLean(40, sidesWorth([0, 1, 3]))).toBe(-sidesLean(10, worth));
	});

	test("the man in the middle goes to the empty side", () => {
		expect(sidesLean(25, sidesWorth([3, 1, 0]))).toBeGreaterThan(0);
		expect(sidesLean(25, sidesWorth([0, 1, 3]))).toBeLessThan(0);
	});

	test("two on each side: nobody is moved", () => {
		const worth = sidesWorth([2, 0, 2]);
		for (const y of [5, 25, 45]) {
			expect(sidesLean(y, worth)).toBeCloseTo(0);
		}
		expect(sidesLean(10, sidesWorth([1, 1, 2]))).toBeCloseTo(0);
	});

	test("every way five can stand is worth something", () => {
		for (let l = 0; l <= 4; l++) {
			for (let r = 0; l + r <= 4; r++) {
				const worth = sidesWorth([l, 4 - l - r, r]);
				expect(worth.every((w) => Number.isFinite(w))).toBe(true);
			}
		}
	});

	test("the sides are the same either way", () => {
		expect([sideOf(5), sideOf(25), sideOf(45)]).toEqual([0, 1, 2]);
	});
});
