// Mates come to the man with the ball one at a time (oneNear.ts).
import { expect, test } from "vitest";
import { ONE_BY, ONE_FAR, oneFloor } from "./oneNear.ts";

test("a mate moves off when another is by the man with it already", () => {
	for (const pace of [0, 1]) {
		expect(oneFloor(pace, 4, 10, 0.5)).toBeGreaterThan(10.3);
		// (Far off him he needn't.)
		expect(oneFloor(pace, 4, ONE_FAR - 1, 0.5)).toBeLessThan(ONE_FAR);
	}
});

test("the floor goes with his draw and how far off he is, nowhere by a jump", () => {
	for (const pace of [0, 1, 2]) {
		for (let by = 1; by < ONE_BY; by += 1.5) {
			for (let d = 1; d < ONE_FAR; d += 1.5) {
				let was = -Infinity;
				for (let u = 0; u <= 1; u += 0.05) {
					const at = oneFloor(pace, by, d, u);
					expect(at).toBeGreaterThanOrEqual(was);
					expect(Math.abs(oneFloor(pace, by, d + 0.1, u) - at)).toBeLessThan(
						0.4,
					);
					was = at;
				}
			}
		}
	}
});
