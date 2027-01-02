import { assert, describe, test } from "vitest";
import { LAG_MOST, LEAD_MOST, leadOn, leadTo, runsOn } from "./clock.ts";

// How far ahead of the sim's the clock on screen may run, or behind it: it runs
// true through live play whichever way the picture comes out.
const line = (type: string, clock: number) => ({ type, clock });
// A line `gap` seconds of the sim's after the last, `shown` in the picture, the
// clock `lead` ahead on that.
const on = (type: string, lead: number, gap: number, shown: number, o = {}) =>
	leadOn(line(type, 300), {
		last: 300 + gap,
		lead,
		was: 300 + gap - lead,
		shown,
		live: true,
		caught: false,
		shot: undefined,
		...o,
	});

describe("the clock on screen beside the sim's", () => {
	test("as far either way as it gets running true, and no further", () => {
		assert.closeTo(on("drb", 0, 1, 1.6), 0.6, 1e-9);
		assert.closeTo(on("drb", 0, 2, 0.8), -1.2, 1e-9);
		assert.closeTo(on("fgaTp", -1.2, 6, 6.9), -0.3, 1e-9);
		assert.strictEqual(on("drb", 0, 1, 9), LEAD_MOST);
		assert.strictEqual(on("drb", -1, 2.5, 0.3), -LAG_MOST);
	});

	test("with the period running out, no further behind than is made up by then", () => {
		const at = (clock: number) =>
			leadOn(line("drb", clock), {
				last: clock + 2,
				lead: 0,
				was: clock + 2,
				shown: 0.5,
				live: true,
				caught: false,
				shot: undefined,
			});
		assert.isAtLeast(at(4), -0.4);
		assert.closeTo(at(0), 0, 1e-9);
	});

	test("a dead ball leaves it as it was", () => {
		const dead = { live: false };
		assert.strictEqual(on("ft", 0.8, 0, 9, dead), 0.8);
		assert.strictEqual(on("ft", -0.8, 0, 9, dead), -0.8);
	});

	test("a trip brings it back a little at a time, from either side", () => {
		assert.closeTo(leadTo(2, 10, LEAD_MOST, LAG_MOST), 0.8, 1e-9);
		assert.closeTo(leadTo(-1.4, 10, LEAD_MOST, LAG_MOST), -0.2, 1e-9);
		// (The shot clock, or the period, leaves it that much at the most.)
		assert.strictEqual(leadTo(2, 1, 0.5, LAG_MOST), 0.5);
		assert.strictEqual(leadTo(-1, 1, LEAD_MOST, 0.2), -0.2);
	});

	test("stopped off a missed free throw with another to come", () => {
		const missed = line("missFt", 300);
		assert.isTrue(runsOn(missed));
		assert.isTrue(runsOn(missed, line("drb", 299.6)));
		assert.isFalse(runsOn(missed, line("ft", 300)));
		assert.isFalse(runsOn(missed, line("sub", 300)));
	});
});
