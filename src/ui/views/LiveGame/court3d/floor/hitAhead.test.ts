import { describe, expect, test } from "vitest";
import { throwOdds, throwsTo, type Upcourt, type UpMen } from "./hitAhead.ts";

// Coming up quickly on the right, a mate out ahead on that wing, alone.
const OPEN: Upcourt = {
	ball: { x: 46, y: 12 },
	pace: 16,
	mate: { x: 22, y: 19 },
	matePace: 6,
	open: 16,
	lane: 8,
};

describe("the pass ahead on the way up", () => {
	test("to an open man out wide on his side, quickly up it", () => {
		const odds = throwOdds(OPEN);
		expect(odds).toBeGreaterThan(0.05);
		for (const worse of [
			{ mate: { x: 22, y: 3 } },
			{ mate: { x: 22, y: -19 } },
			{ mate: { x: 5, y: 12 } },
			{ open: 5 },
			{ pace: 8 },
		]) {
			expect(throwOdds({ ...OPEN, ...worse })).toBeLessThan(odds * 0.6);
		}
	});

	test("never back, nor from under his own basket", () => {
		expect(throwOdds({ ...OPEN, mate: { x: 41, y: 19 } })).toBe(0);
		expect(throwOdds({ ...OPEN, ball: { x: 80, y: 12 } })).toBe(0);
	});

	test("drawn by those odds, to one of his own", () => {
		const still = (x: number, y: number, off: boolean): UpMen => ({
			at: { x, y },
			was: { x, y },
			off,
		});
		const men: UpMen[] = [
			{ at: OPEN.ball, was: { x: 46 + 16 * 0.3, y: 12 }, off: true },
			still(22, 19, true),
			still(60, 0, true),
			still(8, 0, false),
			still(40, 0, false),
		];
		expect(throwsTo(men, 0, 0)).toBe(1);
		expect(throwsTo(men, 0, 0.9)).toBeUndefined();
	});
});
