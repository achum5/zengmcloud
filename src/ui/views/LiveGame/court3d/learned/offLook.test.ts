import { describe, expect, test } from "vitest";
import { type Look, lookOdds, lookWhen } from "./offLook.ts";

const look: Look = {
	toBall: 8,
	toRim: 0,
	pace: 12,
	open: 6,
	lane: 5,
	rim: 20,
	ballRim: 25,
	apart: 18,
	shooter: false,
	other: false,
	assist: false,
	left: 10,
};

describe("the look to a man coming off a screen", () => {
	test("he gets it more running at the ball than away from it", () => {
		expect(lookOdds(look)).toBeGreaterThan(
			lookOdds({ ...look, toBall: -8 }) + 0.1,
		);
	});

	test("he gets it less when he and the way to him are covered", () => {
		expect(lookOdds({ ...look, open: 1, lane: 0 })).toBeLessThan(
			lookOdds(look),
		);
	});

	test("a man who neither shoots nor passes for it gets it less late", () => {
		const other = { ...look, other: true };
		expect(lookOdds({ ...other, left: 2 })).toBeLessThan(lookOdds(other));
	});

	test("when he catches it is spread over the tenths there are", () => {
		const out = new Float64Array(40);
		lookWhen(look, 1, 3, 42, out);
		expect(out.every((p) => p > 0)).toBe(true);
		const all = out.reduce((a, b) => a + b, 0);
		expect(all).toBeLessThanOrEqual(1.001);
		const mean = (l: Look) => {
			const o = new Float64Array(40);
			lookWhen(l, 1, 3, 42, o);
			const n = o.reduce((a, b) => a + b, 0);
			return o.reduce((a, b, i) => a + b * (i + 3), 0) / n;
		};
		// (Sooner to an open one.)
		expect(mean(look)).toBeLessThan(mean({ ...look, open: 1, lane: 0 }));
	});
});
