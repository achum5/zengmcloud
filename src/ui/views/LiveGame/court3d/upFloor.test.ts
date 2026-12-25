import { describe, expect, test } from "vitest";
import {
	type HadIt,
	overBy,
	overPace,
	threwPace,
	upFloorPace,
} from "./upFloor.ts";

const HAD: HadIt[] = ["set", "kept", "out"];

// Off a basket he gets it about 40 ft from half court.
const over = (left: number, u = 0.5) => 40 / upFloorPace(left, u, "set");

describe("how fast the ball comes up the floor", () => {
	test("over half court as soon as NBA teams, by when the shot comes", () => {
		// (Medians: 2.5 s for a shot within 6, 4.1 for one in 9 to 12, 5.4 for
		// one in 18 to 24.)
		expect(over(4)).toBeCloseTo(2.8, 0);
		expect(over(10.5)).toBeCloseTo(4.1, 0);
		expect(over(21)).toBeCloseTo(5.3, 0);
	});
	test("off a ball won live they go, time in hand or not", () => {
		// (With 12 s and more to the shot, over it at 14 ft/s.)
		for (const left of [8.5, 11, 14, 17.5]) {
			for (const had of ["kept", "out"] as const) {
				expect(upFloorPace(left, 0.5, had)).toBeGreaterThan(
					1.1 * upFloorPace(left, 0.5, "set"),
				);
			}
			// (Got out to him on his way up already, no slower.)
			expect(upFloorPace(left, 0.5, "out")).toBeGreaterThanOrEqual(
				upFloorPace(left, 0.5, "kept"),
			);
		}
	});
	test("never slower with less time, nor for a quicker trip", () => {
		for (const had of HAD) {
			for (const u of [0, 0.1, 0.3, 0.5, 0.8, 1]) {
				for (let left = 1; left < 30; left += 0.5) {
					expect(upFloorPace(left + 0.5, u, had)).toBeLessThanOrEqual(
						upFloorPace(left, u, had) + 1e-9,
					);
					expect(
						upFloorPace(left, Math.min(1, u + 0.1), had),
					).toBeGreaterThanOrEqual(upFloorPace(left, u, had));
				}
			}
		}
	});
	test("a man's pace whatever is asked", () => {
		for (const had of HAD) {
			for (const left of [-3, 0, 2, 40]) {
				for (const u of [-1, 0, 1, 2]) {
					expect(upFloorPace(left, u, had)).toBeGreaterThan(4.5);
					expect(upFloorPace(left, u, had)).toBeLessThan(22);
				}
			}
		}
	});
	test("over half court inside 8 seconds, however slow a trip", () => {
		for (const yet of [10, 30, 45]) {
			for (const had of [0, 2, 4]) {
				// (Both his feet and the ball over: a step past the line.)
				expect(had + (yet + 2) / overBy(yet, had)).toBeLessThan(8);
			}
		}
		expect(overBy(0, 7)).toBe(0);
	});
	test("he slows over half court, but the one running it keeps going", () => {
		for (const pace of [6, 8, 10]) {
			expect(overPace(pace, 0.5, 3)).toBeLessThan(0.8 * pace);
			// (And the nearer the middle he has it, the more so.)
			expect(overPace(pace, 0.5, 18)).toBeGreaterThan(
				1.2 * overPace(pace, 0.5, 3),
			);
		}
		for (const wide of [0, 3, 8, 15, 24]) {
			expect(overPace(18, 0.5, wide)).toBeGreaterThan(16);
			for (const u of [0, 0.3, 0.7, 1]) {
				for (let pace = 4; pace < 21; pace++) {
					const on = overPace(pace, u, wide);
					expect(overPace(pace + 1, u, wide)).toBeGreaterThanOrEqual(on);
					expect(on).toBeGreaterThan(2);
				}
			}
		}
	});
	test("the man who threw it in runs, the more so the sooner the ball is up", () => {
		expect(threwPace(4, 0.5)).toBeGreaterThan(13);
		expect(threwPace(7, 0.5)).toBeLessThan(12.5);
		for (const u of [0, 0.5, 1]) {
			for (let by = 2; by < 10; by += 0.5) {
				expect(threwPace(by + 0.5, u)).toBeLessThanOrEqual(threwPace(by, u));
				expect(threwPace(by, u)).toBeLessThan(17);
			}
		}
	});
});
