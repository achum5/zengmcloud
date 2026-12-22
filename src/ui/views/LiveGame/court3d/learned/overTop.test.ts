import { describe, expect, test } from "vitest";
import {
	bounceOdds,
	overOdds,
	offAt,
	passSide,
	passWay,
	SIDE_OUT,
} from "./overTop.ts";

describe("the way a pass goes", () => {
	test("a man in its way: up over him, however short, never into him", () => {
		for (const len of [5, 9, 15, 30]) {
			for (let k = 0; k < 20; k++) {
				expect(passWay(k / 20, len, 0.6, 0.6, 1.25)).toBe("over");
			}
		}
	});
	test("as often over the top as NBA passes that long and that near", () => {
		const share = (len: number, near: number) => {
			let n = 0;
			for (let k = 0; k < 1000; k++) {
				n += passWay((k + 0.5) / 1000, len, near, 3, 1.25) === "over" ? 1 : 0;
			}
			return n / 1000;
		};
		expect(share(10, 1.5)).toBeCloseTo(overOdds(10, 1.5), 2);
		// (A skip pass across the floor goes up over everybody; a short one
		// with nobody near, straight.)
		expect(overOdds(45, 8)).toBeGreaterThan(0.3);
		expect(overOdds(10, 8)).toBeLessThan(0.05);
	});
	test("off the floor: a man a few feet off its way, a short one, most", () => {
		expect(bounceOdds(10, 3.5)).toBeGreaterThan(bounceOdds(25, 3.5));
		expect(bounceOdds(10, 3.5)).toBeGreaterThan(bounceOdds(10, 8));
		const ways = new Set<string>();
		for (let k = 0; k < 100; k++) {
			ways.add(passWay(k / 100, 12, 3.5, 3.5, 1.25));
		}
		expect([...ways].sort()).toEqual(["bounce", "over", "straight"]);
		// (No time to get it up over his head and over them: not over the
		// top - a man right in its way, off the floor if it can go there.)
		for (let k = 0; k < 100; k++) {
			expect(passWay(k / 100, 12, 3.5, 3.5, 1.25, true, false)).not.toBe(
				"over",
			);
		}
		expect(passWay(0.5, 12, 0.6, 0.6, 1.25, true, false)).toBe("bounce");
		expect(passWay(0.5, 12, 0.6, 0.6, 1.25, false, false)).toBe("straight");
		// (No time to bounce it: not bounced.)
		for (let k = 0; k < 100; k++) {
			expect(passWay(k / 100, 12, 3.5, 3.5, 1.25, false)).not.toBe("bounce");
		}
	});
	test("round a man in front of him: let go from out to the open side", () => {
		// (A man `at` ft to the right of the straight way of a 16-ft pass, 5 ft
		// out from the passer.)
		const by = (at: number) =>
			passSide((side) => Math.abs(at - offAt(side, 5, 16)));
		// Nobody near it: straight to him. A man near it: out to the other
		// side of the way from him, the nearer the further.
		expect(by(6).side).toBe(0);
		expect(by(3).side).toBeLessThan(0);
		expect(by(-3).side).toBeGreaterThan(0);
		expect(by(1).side).toBe(-SIDE_OUT);
		expect(by(-1).side).toBe(SIDE_OUT);
		expect(by(1).near).toBeGreaterThan(2.3);
		// (Off it by all of that as he lets it go, none as it is caught.)
		expect(offAt(SIDE_OUT, 1, 16)).toBe(SIDE_OUT);
		expect(offAt(SIDE_OUT, 16, 16)).toBe(0);
	});
});
