import { expect, test } from "vitest";
import { waitIn } from "./awaitScreen.ts";

test("the farther up his draw, the more he goes in", () => {
	for (const pace of [-3, 0, 5, 12]) {
		let was = -Infinity;
		for (const u of [0.02, 0.2, 0.5, 0.8, 0.98]) {
			const d = waitIn(8, 25, pace, u);
			expect(d).toBeGreaterThan(was);
			was = d;
		}
	}
});

test("a man standing out there with a screen coming hardly goes in", () => {
	expect(Math.abs(waitIn(10, 25, 0, 0.5))).toBeLessThan(0.6);
	expect(waitIn(10, 25, 0, 0.9)).toBeLessThan(2.1);
	// (One already on his way in goes on.)
	expect(waitIn(10, 25, 10, 0.5)).toBeGreaterThan(1.5);
});

test("past the ends of the table, its ends", () => {
	expect(waitIn(40, 60, 30, 1)).toBe(waitIn(17.5, 35, 12, 0.98));
	expect(waitIn(0, 5, -9, 0)).toBe(waitIn(2.5, 20, -3, 0.02));
});
