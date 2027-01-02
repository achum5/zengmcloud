import { describe, expect, test } from "vitest";
import {
	bounceOdds,
	overAirFor,
	overRoom,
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

	test("goes as far over a man near its way as NBA passes do", () => {
		// 1.5 ft over the hand of one right under it, just under that of one
		// 4-5 ft off, nothing to get over farther out.
		expect(overRoom(0, 0.5, 999)).toBeCloseTo(1.5, 5);
		expect(overRoom(4.5, 0.5, 999)).toBeCloseTo(-0.4, 5);
		expect(overRoom(7, 0.5, 999)).toBe(-Infinity);
		for (let off = 0; off < 6; off += 0.5) {
			for (let u = 0.1; u < 1; u += 0.1) {
				expect(overRoom(off, u, 12)).toBeGreaterThanOrEqual(
					overRoom(off, u - 0.1, 12),
				);
			}
		}
		// (Just out of the passer's hands it is not up there yet: 8.3 to 8.7 ft
		// over a man who reaches 8.7.)
		expect(overRoom(0, 0.5, 3.5)).toBeCloseTo(0, 0);
		expect(overRoom(0, 0.5, 3.5)).toBeLessThan(overRoom(0, 0.5, 8));
		// Halfway to him, from hands 7.5 ft up, over a man who reaches 8.7: most
		// of a second in the air, as NBA passes over a man are.
		const air = overAirFor(8.7 + overRoom(1, 0.5, 999) - 7.5, 0.5);
		expect(air).toBeGreaterThan(750);
		expect(air).toBeLessThan(950);
	});
});
