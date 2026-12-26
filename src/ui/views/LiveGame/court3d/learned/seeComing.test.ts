// Mates make room before they are by the ball (seeComing.ts).
import { expect, test } from "vitest";
import { passScreenShot } from "./passScreen.ts";
import { SEE_BAND, SEE_ON, seeRoom } from "./seeComing.ts";

test("the farther of two on their way to the ball eases off, not the nearer", () => {
	expect(seeRoom(9, 6, false, SEE_ON, 4)).toBeGreaterThan(0.5);
	expect(seeRoom(6, 9, false, SEE_ON, 4)).toBe(0);
	// (But for one who has something to do there.)
	expect(seeRoom(6, 9, true, SEE_ON, 4)).toBeGreaterThan(0.5);
	// (Alone with him there, or neither to be there: no need.)
	expect(seeRoom(9, 30, false, SEE_ON, 4)).toBe(0);
	expect(seeRoom(20, 6, true, SEE_ON, 4)).toBe(0);
});

test("the sooner he sees it the easier he goes, and never by a jerk", () => {
	for (let mine = 1; mine < 16; mine += 0.5) {
		let was = Infinity;
		for (let on = 1; on <= 24; on++) {
			const more = seeRoom(mine, 0.5, false, on, 4);
			expect(more).toBeLessThanOrEqual(was);
			// (1.5 ft in 0.4 s and 0.4 s: 9 ft/s2.)
			expect(more).toBeLessThan(1.5);
			expect(
				Math.abs(seeRoom(mine + 0.1, 0.5, false, on, 4) - more),
			).toBeLessThan(0.11);
			was = more;
		}
	}
	expect(SEE_BAND).toBeGreaterThan(0);
});

test("a screen comes along to the man who shoots it, however soon he does", () => {
	for (let s = 0; s < 6; s += 0.1) {
		expect(passScreenShot(s)).toBeGreaterThan(1);
		expect(Math.abs(passScreenShot(s + 0.1) - passScreenShot(s))).toBeLessThan(
			0.35,
		);
	}
});
