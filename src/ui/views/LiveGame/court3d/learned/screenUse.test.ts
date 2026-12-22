import { describe, expect, test } from "vitest";
import { dueIn, walkBy } from "./screenCome.ts";
import {
	paceAfter,
	paceCome,
	pacePlan,
	roomTo,
	wayAfter,
} from "./screenUse.ts";

const DRAWS = [0.02, 0.2, 0.5, 0.8, 0.98];

describe("a man with it coming to a screen", () => {
	test("waits, then goes: quicker the sooner it is, and as quick as it is set", () => {
		for (const hk of [6, 9, 14]) {
			expect(pacePlan(6, hk, 0.5)).toBeGreaterThan(pacePlan(10, hk, 0.5) + 0.5);
			expect(pacePlan(10, hk, 0.5)).toBeGreaterThan(
				pacePlan(16, hk, 0.5) + 0.5,
			);
		}
		// (10 ft/s or so as it is set.)
		expect(paceAfter(0, 0.5)).toBeGreaterThan(3.8);
		expect(paceAfter(0, 0.5)).toBeLessThan(4.4);
	});
	test("off it, the quicker he goes the straighter at the rim", () => {
		for (const tau of [3, 6, 10, 15, 19]) {
			for (const v of [0.2, 0.5, 0.8]) {
				expect(wayAfter(tau, 0.95, v)).toBeGreaterThan(wayAfter(tau, 0.1, v));
				expect(wayAfter(tau, 0.5, v)).toBeLessThanOrEqual(1);
				expect(wayAfter(tau, 0.5, v)).toBeGreaterThanOrEqual(-1);
			}
		}
	});
	test("the more his draw, the more ground, nowhere more than a man can run", () => {
		for (let q = 1; q < DRAWS.length; q++) {
			const [a, b] = [DRAWS[q - 1]!, DRAWS[q]!];
			for (let ts = 1; ts <= 25; ts++) {
				for (const hk of [2, 5, 9, 15, 30]) {
					expect(pacePlan(ts, hk, b)).toBeGreaterThanOrEqual(
						pacePlan(ts, hk, a),
					);
					expect(pacePlan(ts, hk, b)).toBeLessThan(8);
				}
			}
			for (const kg of [0, 2, 6, 11, 14]) {
				for (const hk of [2, 5, 9, 15, 30]) {
					expect(paceCome(kg, hk, b)).toBeGreaterThanOrEqual(
						paceCome(kg, hk, a),
					);
				}
			}
		}
	});
});

describe("a screener coming to a screen", () => {
	test("makes up the ground he has left by when it is due", () => {
		for (const far of [6, 10, 15]) {
			// (At his median draw, looked up again each 0.2 s from 2.5 s out.)
			let d = far;
			for (let ts = 25; ts > 0; ts -= 2) {
				d = Math.max(0, d - (walkBy(ts, d, 0.5) * 2) / Math.min(4, ts));
			}
			expect(d).toBeLessThan(2.5);
		}
	});
	test("there early he waits, and one far off with little left runs", () => {
		expect(Math.abs(walkBy(8, 1, 0.5))).toBeLessThan(1.5);
		expect(walkBy(4, 12, 0.5)).toBeGreaterThan(4);
	});
});

describe("a screen planned", () => {
	test("is due no sooner than its screener could be there", () => {
		for (let ft = 3; ft < 28; ft++) {
			expect(dueIn(ft + 1)).toBeGreaterThanOrEqual(dueIn(ft));
			// (No quicker than a man can run.)
			expect(ft / (dueIn(ft) / 10)).toBeLessThan(22);
		}
		expect(dueIn(1)).toBeLessThanOrEqual(1);
	});
	test("has the man it is for closing on his screener, the farther off the more", () => {
		for (const ts of [4, 6, 8, 10]) {
			for (const hk of [8, 12, 18]) {
				expect(roomTo(ts, hk)).toBeLessThan(0);
				expect(roomTo(ts, hk + 4)).toBeLessThanOrEqual(roomTo(ts, hk));
			}
		}
		// (Far off in time, he need not yet.)
		expect(roomTo(25, 8)).toBeGreaterThan(0);
	});
});
