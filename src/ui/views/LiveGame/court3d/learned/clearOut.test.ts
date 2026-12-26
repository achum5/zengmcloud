// Mates leave the place the next catch is to be their room (clearOut.ts).
import { expect, test } from "vitest";
import {
	actRoom,
	CAUGHT_ROW,
	caughtRoom,
	caughtRow,
	CLEAR_FAR,
	CLEAR_LAST,
	clearFloor,
	clearMore,
} from "./clearOut.ts";

test("a mate stood on it moves off as it comes, one well off it needn't", () => {
	for (const soon of [6, 12, 20]) {
		expect(clearFloor(soon, 4, 0, 0.5)).toBeGreaterThan(4.3);
		expect(clearFloor(soon, CLEAR_FAR, 0, 0.3)).toBeLessThan(CLEAR_FAR);
		// (Going already, he goes on.)
		expect(clearFloor(soon, 8, 10, 0.5)).toBeGreaterThan(
			clearFloor(soon, 8, 0, 0.5) + 2.5,
		);
	}
});

test("the floor goes with his draw and how far off it he is, nowhere by a jump", () => {
	for (const pace of [-6, 0, 9]) {
		for (let soon = 4; soon <= CLEAR_LAST; soon += 4) {
			for (let d = 2; d < CLEAR_FAR; d += 1.5) {
				let was = -Infinity;
				for (let u = 0.05; u < 1; u += 0.05) {
					const at = clearFloor(soon, d, pace, u);
					expect(at).toBeGreaterThanOrEqual(was);
					expect(
						Math.abs(clearFloor(soon, d + 0.1, pace, u) - at),
					).toBeLessThan(0.6);
					was = at;
				}
			}
		}
	}
});

test("caught where there is room, inside most of all, and screens and cuts leave it", () => {
	const inside = 11;
	const row = new Float64Array(CAUGHT_ROW);
	expect(caughtRow(inside, row)).toBe(true);
	expect(caughtRoom(row, 5)).toBeLessThan(caughtRoom(row, 16) - 0.1);
	expect(caughtRoom(row, 30)).toBe(0);
	expect(caughtRow(1, row)).toBe(false);
	expect(actRoom(inside, 5)).toBeLessThan(-1.5);
	expect(actRoom(inside, 20)).toBeGreaterThan(actRoom(inside, 5) + 1);
	expect(actRoom(inside, 30)).toBe(0);
	expect(actRoom(1, 5)).toBeCloseTo(0, 1);
});

test("the longer he will keep it down low, the more of them near it go", () => {
	// (Shot at once, or out on the arc, or from far off it already: as ever.)
	expect(clearMore(11, 5, 6)).toBe(0);
	expect(clearMore(24, 40, 6)).toBe(0);
	expect(clearMore(11, 40, 20)).toBe(0);
	expect(clearMore(11, 16, 6)).toBeGreaterThan(0.5);
	expect(clearMore(11, 40, 6)).toBeGreaterThan(clearMore(11, 16, 6) + 0.5);
	expect(clearMore(11, 40, 6)).toBeGreaterThan(clearMore(11, 40, 14));
});
