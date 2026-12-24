import { expect, test } from "vitest";
import { lookAfter } from "./resolution.ts";

test("the card is timed less and less often at a picture the same size", () => {
	const at: number[] = [];
	for (let t = 0, n = 0; t < 10 * 60_000; n++) {
		t += lookAfter(n);
		at.push(t / 1000);
	}
	// (The first few a while apart: what the card has time for is decided on
	// them.)
	expect(at.slice(0, 4)).toEqual([5, 10, 15, 20]);
	// (A look is a frame lost: a handful in a game's first two minutes, then
	// one every two.)
	expect(at.filter((s) => s <= 120).length).toBeLessThanOrEqual(7);
	expect(at.at(-1)! - at.at(-2)!).toBe(120);
});
