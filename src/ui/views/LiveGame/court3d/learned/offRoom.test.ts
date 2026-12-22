import { describe, expect, test } from "vitest";
import { OFF_ROOM_FAR, offRoom } from "./offRoom.ts";

const draws = [0, 0.1, 0.25, 0.5, 0.75, 0.9, 1];

describe("room between two mates off the ball", () => {
	test("two about to run into each other come apart more than on", () => {
		// (2 ft apart and closing at 6 ft/s: on as they are, through each
		// other by then.)
		expect(offRoom(2, -6, 0.5)).toBeGreaterThan(2);
		for (const u of draws) {
			expect(offRoom(2, -6, u)).toBeGreaterThanOrEqual(0);
		}
	});

	test("two standing apart stay about where they are", () => {
		for (let d = 3; d <= OFF_ROOM_FAR; d++) {
			expect(Math.abs(offRoom(d, 0, 0.5) - d)).toBeLessThan(1);
		}
	});

	test("more room the higher the draw, less the faster they close", () => {
		for (const d of [1, 4, 8, 11]) {
			for (let k = 1; k < draws.length; k++) {
				expect(offRoom(d, -3, draws[k]!)).toBeGreaterThanOrEqual(
					offRoom(d, -3, draws[k - 1]!),
				);
			}
		}
		expect(offRoom(10, -12, 0.5)).toBeLessThan(offRoom(10, 0, 0.5) - 2);
	});
});
