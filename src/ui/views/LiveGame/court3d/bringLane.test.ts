import { describe, expect, test } from "vitest";
import { laneAtHalf, sideInCatch, throwInCatch } from "./bringLane.ts";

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
