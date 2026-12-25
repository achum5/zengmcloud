import { describe, expect, test } from "vitest";
import type { Pt } from "./geometry.ts";
import {
	outletDribbled,
	outletMeet,
	outletOnWay,
	outletRelease,
} from "./outletCatch.ts";

const h = { x: 12, y: 25 };
const from = (q: Pt, p: Pt) => Math.hypot(q.x - p.x, q.y - p.y);
// (There by `ms`, at 15 ft/s from R.)
const by = (R: Pt, ms: number) => (q: Pt) => from(q, R) / 15 <= ms / 1000;

describe("where the first pass off a board is caught", () => {
	const R = { x: 22, y: 34 };
	const meet = { x: 40, y: 42 };

	test("as planned, if he can be there", () => {
		expect(outletOnWay(h, R, meet, by(R, 5000))).toEqual(meet);
	});

	test("on his way there, as far as he has got, if he can't", () => {
		const q = outletOnWay(h, R, meet, by(R, 700));
		expect(from(q, R)).toBeLessThanOrEqual(10.5);
		expect(from(q, R)).toBeGreaterThan(8);
		expect(from(q, R) + from(q, meet)).toBeCloseTo(from(R, meet), 5);
	});

	test("never handed to him", () => {
		const near = { x: 14, y: 27 };
		const q = outletOnWay(h, near, meet, by(near, 0));
		expect(from(q, h)).toBeGreaterThanOrEqual(6);
	});

	test("up the floor of the man who won it, out to the side he is on", () => {
		for (const u of [0.1, 0.5, 0.9]) {
			const m = outletMeet(h, R, 1, u, 0.5);
			expect(m.side).toBe(1);
			expect(m.up).toBeGreaterThan(5);
			expect(Math.hypot(m.up, m.out)).toBeGreaterThanOrEqual(6);
		}
	});
});

describe("when it goes", () => {
	const draws = Array.from({ length: 101 }, (_, i) => i / 100);

	test("half of them within a second of when he has it", () => {
		const soon = draws.filter((u) => outletRelease(u) < 1000).length;
		expect(soon / draws.length).toBeGreaterThan(0.6);
		expect(soon / draws.length).toBeLessThan(0.8);
	});

	test("the longer he keeps it, the more often he brings it up on his dribble", () => {
		const share = (ms: number) =>
			draws.filter((u) => outletDribbled(ms, u)).length / draws.length;
		expect(share(300)).toBeLessThan(0.12);
		expect(share(1250)).toBeGreaterThan(share(750) + 0.15);
		expect(share(3000)).toBeGreaterThan(0.6);
	});
});
