// Mates leave the place the next catch is to be their room (clearOut.ts).
import { expect, test } from "vitest";
import {
	actRoom,
	caughtRoom,
	CLEAR_FAR,
	CLEAR_LAST,
	clearFloor,
} from "./clearOut.ts";

test("a mate stood on it moves off as it comes, one well off it needn't", () => {
	for (const r of [8, 13, 22]) {
		for (const soon of [6, 12, 20]) {
			expect(clearFloor(r, soon, 4, 0.5)).toBeGreaterThan(4.3);
			expect(clearFloor(r, soon, CLEAR_FAR, 0.3)).toBeLessThan(CLEAR_FAR);
		}
	}
});

test("the floor goes with his draw and how far off it he is, nowhere by a jump", () => {
	for (const r of [10, 24]) {
		for (let soon = 4; soon <= CLEAR_LAST; soon += 4) {
			for (let d = 2; d < CLEAR_FAR; d += 1.5) {
				let was = -Infinity;
				for (let u = 0.05; u < 1; u += 0.05) {
					const at = clearFloor(r, soon, d, u);
					expect(at).toBeGreaterThanOrEqual(was);
					expect(Math.abs(clearFloor(r, soon, d + 0.1, u) - at)).toBeLessThan(
						0.6,
					);
					was = at;
				}
			}
		}
	}
});

test("caught where there is room, inside most of all, and screens and cuts leave it", () => {
	const inside = 11;
	expect(caughtRoom(inside, 5)).toBeLessThan(caughtRoom(inside, 16) - 0.5);
	expect(actRoom(inside, 5)).toBeLessThan(-1.5);
	expect(actRoom(inside, 20)).toBeCloseTo(0, 1);
	expect(actRoom(1, 5)).toBeCloseTo(0, 1);
});
