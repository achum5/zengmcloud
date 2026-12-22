import { describe, expect, test } from "vitest";
import { rngOf } from "./engine.ts";
import { goAt, goLeast, heldOdds, holdFive } from "./holds.ts";

describe("when they hold it", () => {
	const trip = { trip: 15, left: 3, last: false, lead: -7 };
	test("the last shot of a quarter, whatever the score", () => {
		expect(heldOdds(trip)).toBeGreaterThan(0.5);
		expect(heldOdds({ ...trip, left: 20 })).toBe(0);
		// (No time to.)
		expect(heldOdds({ ...trip, trip: 4 })).toBe(0);
	});
	test("the last shot of the game only if it is close", () => {
		expect(heldOdds({ ...trip, last: true, lead: 0 })).toBeGreaterThan(0.5);
		expect(heldOdds({ ...trip, last: true, lead: -7 })).toBe(0);
	});
	test("ahead late, some of the time - behind, never", () => {
		const late = { trip: 18, left: 80, last: true, lead: 6 };
		expect(heldOdds(late)).toBeGreaterThan(0.2);
		expect(heldOdds({ ...late, lead: -6 })).toBe(0);
		expect(heldOdds({ ...late, left: 400 })).toBe(0);
		expect(heldOdds({ ...late, last: false })).toBe(0);
	});
});

describe("how they hold it", () => {
	test("the play begins with a few seconds left", () => {
		for (let u = 0; u < 1; u += 0.05) {
			expect(goAt(16, u)).toBeGreaterThan(0);
			expect(goAt(16, u)).toBeLessThan(9.7);
			expect(goAt(6, u)).toBeLessThanOrEqual(3.6);
		}
		expect(goAt(16, 0.5)).toBeCloseTo(4, 0);
		// (With time for a man who has yet to be given it to get there.)
		expect(goLeast(30, false)).toBeGreaterThan(goLeast(30, true));
	});
	test("the man with it out top, all five on the floor and apart", () => {
		const now = [
			[40, 28],
			[30, 8],
			[28, 42],
			[36, 14],
			[33, 36],
		] as [number, number][];
		const far: number[] = [];
		for (let seed = 1; seed <= 200; seed++) {
			const five = holdFive(now, rngOf(seed));
			expect(five).toHaveLength(5);
			for (const [k, [x, y]] of five.entries()) {
				expect(x).toBeGreaterThanOrEqual(0);
				expect(x).toBeLessThanOrEqual(47);
				expect(y).toBeGreaterThanOrEqual(-1);
				expect(y).toBeLessThanOrEqual(51);
				for (const [px, py] of five.slice(k + 1)) {
					expect(Math.hypot(px - x, py - y)).toBeGreaterThan(1.5);
				}
			}
			far.push(Math.hypot(five[0]![0] - 5.25, five[0]![1] - 25));
		}
		far.sort((a, b) => a - b);
		expect(far[100]).toBeGreaterThan(30);
	});
});
