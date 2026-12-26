import { expect, test } from "vitest";
import { caughtAtOdds, caughtOdds, reachLog } from "./catchWhere.ts";

// One patch, its middle `out` ft from a man at 0, 0 along x, `wide` ft wide.
const patch = (out: number, wide: number) => ({
	lw: Float32Array.of(0),
	mu: Float32Array.of(out / 10, 0),
	ls: Float32Array.of(Math.log(wide / 10), Math.log(wide / 10)),
});

test("a pass in by the rim counts for less than the planner has it, one to the arc for more", () => {
	// (For what comes of it in whole trips: catchWhere.ts.)
	for (const r of [0, 4, 8]) {
		expect(caughtAtOdds(r)).toBeGreaterThan(0);
		expect(caughtAtOdds(r)).toBeLessThan(0.3);
		expect(caughtAtOdds(r)).toBeLessThanOrEqual(caughtAtOdds(r + 4));
	}
	expect(caughtAtOdds(14)).toBeLessThan(1);
	expect(caughtAtOdds(26)).toBeGreaterThan(1);
	expect(caughtAtOdds(34)).toBeLessThan(0.7);
	expect(caughtAtOdds(60)).toBe(caughtAtOdds(38));
});

test("where he can be: near his way as likely as not, past an NBA man's reach hardly", () => {
	expect(Math.exp(reachLog(0, 10))).toBeGreaterThan(0.99);
	expect(Math.exp(reachLog(7, 10))).toBeGreaterThan(0.9);
	expect(Math.exp(reachLog(14, 10))).toBeLessThan(0.05);
	// (The same 14 ft with 2 s to get there.)
	expect(Math.exp(reachLog(14, 20))).toBeGreaterThan(0.9);
	// (And never no odds at all: the nearest of them still wins.)
	expect(reachLog(60, 2)).toBeGreaterThan(-Infinity);
	expect(reachLog(60, 2)).toBeLessThan(reachLog(40, 2));
});

test("a man's odds are his places' all told", () => {
	const at = (x: number) => (x > 10 ? 1 : 0);
	expect(caughtOdds(patch(20, 1), 0, 0, at)).toBeCloseTo(1);
	expect(caughtOdds(patch(5, 1), 0, 0, at)).toBeCloseTo(0);
	// (Half in, half out: one of the four round the middle past the line.)
	expect(caughtOdds(patch(10, 3), 0, 0, at)).toBeCloseTo(0.25);
});
