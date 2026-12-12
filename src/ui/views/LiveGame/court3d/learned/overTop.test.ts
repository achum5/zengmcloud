import { describe, expect, test } from "vitest";
import { bounceOdds, overOdds, passWay } from "./overTop.ts";

describe("the way a pass goes", () => {
	test("a man in its way: up over him, however short, never into him", () => {
		for (const len of [5, 9, 15, 30]) {
			for (let k = 0; k < 20; k++) {
				expect(passWay(k / 20, len, 0.6, 1.25)).toBe("over");
			}
		}
	});
	test("as often over the top as NBA passes that long and that near", () => {
		const share = (len: number, near: number) => {
			let n = 0;
			for (let k = 0; k < 1000; k++) {
				n += passWay((k + 0.5) / 1000, len, near, 1.25) === "over" ? 1 : 0;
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
			ways.add(passWay(k / 100, 12, 3.5, 1.25));
		}
		expect([...ways].sort()).toEqual(["bounce", "over", "straight"]);
		// (No time to get it up over his head and over them: not over the
		// top - a man right in its way, off the floor if it can go there.)
		for (let k = 0; k < 100; k++) {
			expect(passWay(k / 100, 12, 3.5, 1.25, true, false)).not.toBe("over");
		}
		expect(passWay(0.5, 12, 0.6, 1.25, true, false)).toBe("bounce");
		expect(passWay(0.5, 12, 0.6, 1.25, false, false)).toBe("straight");
		// (No time to bounce it: not bounced.)
		for (let k = 0; k < 100; k++) {
			expect(passWay(k / 100, 12, 3.5, 1.25, false)).not.toBe("bounce");
		}
	});
});
