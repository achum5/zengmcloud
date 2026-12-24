import { expect, test } from "vitest";
import { takeOutTimes, takesOutAt } from "./takeOut.ts";

const DRAWS = Array.from({ length: 49 }, (_, i) => (i + 0.5) / 49);
const middle = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;

test("straight out from where he got it, a step past the line", () => {
	for (const wide of [-6, 0, 6]) {
		const spots = DRAWS.flatMap((u) =>
			DRAWS.map((v) => takesOutAt(wide, u, v)),
		);
		expect(Math.abs(middle(spots.map((s) => s.wide)) - wide)).toBeLessThan(0.5);
		for (const s of spots) {
			// (His front foot, a stride ahead of him, behind it too.)
			expect(s.deep).toBeGreaterThan(1.8);
			expect(s.deep).toBeLessThan(3.5);
			expect(Math.abs(s.wide - wide)).toBeLessThan(5);
		}
	}
});

test("out at a jog or a walk, and a beat with it out there", () => {
	const all = DRAWS.flatMap((u) =>
		DRAWS.map((v) => takeOutTimes(6, u, v, false)),
	);
	expect(middle(all.map((x) => x.going))).toBeGreaterThan(800);
	expect(middle(all.map((x) => x.going))).toBeLessThan(1300);
	expect(middle(all.map((x) => x.dwell))).toBeLessThan(500);
	// In a hurry, sooner.
	const quick = DRAWS.map((u) => takeOutTimes(6, u, u, true));
	expect(middle(quick.map((x) => x.going))).toBeLessThan(
		middle(all.map((x) => x.going)),
	);
});

test("in by when the clock has it in, if that can be done", () => {
	for (const u of DRAWS) {
		for (const within of [900, 1500, 3000, 5000]) {
			const { going, dwell } = takeOutTimes(6, u, 1 - u, false, within, 700);
			expect(going).toBeGreaterThanOrEqual(700);
			expect(going + dwell).toBeCloseTo(within, 6);
		}
		// (No quicker than he can go.)
		expect(takeOutTimes(6, u, u, true, 200, 700)).toEqual({
			going: 700,
			dwell: 0,
		});
	}
});
