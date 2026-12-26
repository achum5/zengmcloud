// The ball screen that comes with a pass (passScreen.ts).
import { expect, test } from "vitest";
import { passScreenOdds, passScreenShot } from "./passScreen.ts";

test("the man who shoots it soon after has one most often", () => {
	expect(passScreenShot(2)).toBeGreaterThan(passScreenShot(5));
	expect(passScreenShot(0.6)).toBeLessThan(passScreenShot(2));
});

test("the man who threw it and follows it comes most", () => {
	const odds = (kind: 1 | 2, ft: number, toward: number) =>
		passScreenOdds({ kind, ft, toward, taller: 0 }, 26, 5, 3);
	expect(odds(1, 10, 6)).toBeGreaterThan(odds(1, 10, -3));
	expect(odds(1, 10, 0)).toBeGreaterThan(odds(1, 22, 0));
	expect(odds(2, 8, 0)).toBeGreaterThan(odds(2, 20, 0));
});
