import { describe, expect, test } from "vitest";
import { upFloorPace } from "./upFloor.ts";

// Off a basket he gets it about 40 ft from half court.
const over = (left: number, u = 0.5) => 40 / upFloorPace(left, u);

describe("how fast the ball comes up the floor", () => {
	test("over half court as soon as NBA teams, by when the shot comes", () => {
		// (Medians: 2.5 s for a shot within 6, 4.1 for one in 9 to 12, 5.4 for
		// one in 18 to 24.)
		expect(over(4)).toBeCloseTo(2.8, 0);
		expect(over(10.5)).toBeCloseTo(4.1, 0);
		expect(over(21)).toBeCloseTo(5.3, 0);
	});
	test("never slower with less time, nor for a quicker trip", () => {
		for (const u of [0, 0.1, 0.3, 0.5, 0.8, 1]) {
			for (let left = 1; left < 30; left += 0.5) {
				expect(upFloorPace(left + 0.5, u)).toBeLessThanOrEqual(
					upFloorPace(left, u) + 1e-9,
				);
				expect(upFloorPace(left, Math.min(1, u + 0.1))).toBeGreaterThanOrEqual(
					upFloorPace(left, u),
				);
			}
		}
	});
	test("a man's pace whatever is asked", () => {
		for (const left of [-3, 0, 2, 40]) {
			for (const u of [-1, 0, 1, 2]) {
				expect(upFloorPace(left, u)).toBeGreaterThan(4.5);
				expect(upFloorPace(left, u)).toBeLessThan(19);
			}
		}
	});
});
