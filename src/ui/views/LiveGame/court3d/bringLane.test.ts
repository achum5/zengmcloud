import { describe, expect, test } from "vitest";
import {
	laneAhead,
	laneAtHalf,
	lanePaced,
	sideInCatch,
	throwInCatch,
	topOff,
} from "./bringLane.ts";

const DRAWS = Array.from({ length: 99 }, (_, i) => (i + 1) / 100);
const median = (list: number[]) =>
	list.toSorted((a, b) => a - b)[Math.floor(list.length / 2)]!;

describe("the way up the floor with it", () => {
	test("got it out by a sideline, he comes up that side", () => {
		for (const up of [10, 20, 32]) {
			const lanes = DRAWS.map((u) => laneAtHalf(up, 18, u));
			expect(median(lanes)).toBeGreaterThan(9);
			expect(lanes.filter((y) => y < 0).length).toBeLessThan(25);
		}
	});

	test("got it in the middle, he does not stay there", () => {
		const off = DRAWS.map((u) => Math.abs(laneAtHalf(14, 1, u)));
		expect(median(off)).toBeGreaterThan(6);
	});

	test("up a side, the play starts from that side, clear of the rest", () => {
		const wings = [
			[-21.8, 13.2],
			[21.8, 13.2],
		] as const;
		expect(topOff(2, 25.5, [...wings])).toBeCloseTo(2);
		expect(topOff(16, 25.5, [...wings])).toBeGreaterThan(9);
		expect(topOff(-16, 25.5, [...wings])).toBeLessThan(-9);
		// (A mate at the slot on his side: he starts it nearer the middle.)
		const slot = topOff(16, 25.5, [...wings, [13, 22]]);
		expect(slot).toBeGreaterThanOrEqual(0);
		expect(slot).toBeLessThan(4);
	});

	test("walking it up, up the middle; on the run, up a side", () => {
		// (As far off the middle as NBA men at any pace were.)
		const any = DRAWS.map((u) => laneAtHalf(20, 9, u));
		const middle = (pace: number) =>
			any.filter((off) => Math.abs(lanePaced(off, pace)) < 8).length;
		expect(middle(6)).toBeGreaterThan(50);
		expect(middle(13)).toBeLessThan(30);
		for (const pace of [3, 7, 12, 25]) {
			for (const off of [-24, -9, 0, 4, 24]) {
				const to = lanePaced(off, pace);
				expect(Math.abs(to)).toBeLessThan(24.5);
				expect(to * off).toBeGreaterThanOrEqual(0);
			}
			expect(lanePaced(12, pace)).toBeGreaterThan(lanePaced(6, pace));
		}
	});

	test("to throw it ahead, he goes up the side he throws it to", () => {
		const from = (wide: number) => DRAWS.map((u) => laneAhead(wide, u));
		const middle = (list: number[]) =>
			list.filter((y) => Math.abs(y) < 8).length / list.length;
		expect(middle(from(3))).toBeLessThan(0.42);
		expect(middle(from(9))).toBeLessThan(0.28);
		expect(median(from(3))).toBeGreaterThan(8);
		// (Across the floor from it, he stays on his own as often as not.)
		expect(median(from(-14))).toBeLessThan(0);
		for (const wide of [-25, -6, 0, 6, 25]) {
			for (const y of from(wide)) {
				expect(Math.abs(y)).toBeLessThan(25);
			}
		}
	});

	test("in bounds, wherever and however it falls", () => {
		for (const u of [0, ...DRAWS, 1]) {
			for (const up of [0, 15, 40]) {
				for (const wide of [0, 9, 25]) {
					expect(Math.abs(laneAtHalf(up, wide, u))).toBeLessThan(25);
				}
			}
			for (const v of [0, 0.5, 1]) {
				const base = throwInCatch(u, v);
				expect(base.up).toBeGreaterThan(0);
				expect(base.up).toBeLessThan(47);
				expect(Math.abs(base.wide)).toBeLessThan(25);
				const side = sideInCatch(u, v);
				expect(side.inFrom).toBeGreaterThan(0);
				expect(side.inFrom).toBeLessThan(50);
			}
		}
	});

	test("a throw-in is caught as far up and out as NBA ones", () => {
		const base = DRAWS.map((u) => throwInCatch(u, 0.5));
		expect(Math.abs(median(base.map((p) => p.up)) - 13)).toBeLessThan(2);
		const wide = DRAWS.map((v) => throwInCatch(0.5, v).wide);
		expect(Math.abs(median(wide) - 9)).toBeLessThan(2.5);
	});
});
