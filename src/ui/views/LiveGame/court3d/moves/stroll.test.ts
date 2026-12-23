import { expect, test } from "vitest";
import { LEG } from "./bearing.ts";
import {
	strollHeel,
	strollRoll,
	strolls,
	strollUp,
	type Stroll,
	type StrollFoot,
} from "./stroll.ts";

// A man walking straight on at 4.4 feet a second, a step of 2.4 feet each
// 545 ms, each foot down for 62% of its stride: at `u` of the way through.
const STRIDE_MS = 1090;
const DOWN = 0.62;
const STEP = 2.4;
const foot = (u: number): StrollFoot => {
	const at = ((u % 1) + 1) % 1;
	const since = at * STRIDE_MS;
	const down = DOWN * STRIDE_MS;
	const front = STEP / 2 + 0.2;
	return at < DOWN
		? {
				ahead: front - (at / DOWN) * STEP,
				since,
				until: down - since,
				yaw: 0,
			}
		: {
				ahead: front - STEP + ((at - DOWN) / (1 - DOWN)) * STEP,
				since,
				until: down - since,
				yaw: 0,
			};
};
const at = (u: number, own = 0.5): Stroll => {
	const out = {} as Stroll;
	strolls([foot(u), foot(u + 0.5)], 0.3, () => own, out);
	return out;
};
const ROUND = Array.from({ length: 40 }, (_, i) => i / 40);

test("walks up straight, his hips riding high and level", () => {
	const hips = ROUND.map((u) => at(u).hips);
	// (All but as high as he stands, and no more than a couple of inches up
	// and down.)
	expect(Math.min(...hips)).toBeGreaterThan(0.3 + LEG * 0.93);
	expect(Math.max(...hips)).toBeLessThanOrEqual(0.3 + LEG);
	expect(Math.max(...hips) - Math.min(...hips)).toBeLessThan(0.2);
	for (const u of ROUND) {
		expect(at(u, 0).lean).toBeGreaterThanOrEqual(0);
		expect(at(u, 1).lean).toBeLessThan(8);
	}
});

test("his arms hang, and swing against his legs", () => {
	for (const u of ROUND) {
		const s = at(u);
		const x = foot(u).ahead - foot(u + 0.5).ahead;
		if (Math.abs(x) > 0.5) {
			// (His right leg out in front, his left arm.)
			expect(Math.sign(s.shF - s.shN)).toBe(Math.sign(x));
		}
		expect(Math.abs(s.shN)).toBeLessThan(35);
		expect(s.elN).toBeLessThan(45);
	}
});

test("nothing thrown over from one moment to the next", () => {
	const N = 400;
	for (let i = 0; i < N; i++) {
		const a = at(i / N);
		const b = at((i + 1) / N);
		expect(Math.abs(a.hips - b.hips)).toBeLessThan(0.02);
		expect(Math.abs(a.shN - b.shN)).toBeLessThan(2);
	}
	// Nor as a foot steps right round behind him, from the one side to the
	// other.
	const turned = (yaw: number) => {
		const out = {} as Stroll;
		strolls([{ ...foot(0.2), yaw }, foot(0.7)], 0.3, () => 0.5, out);
		return out.legs;
	};
	expect(
		Math.abs(turned(Math.PI - 0.01) - turned(-Math.PI + 0.01)),
	).toBeLessThan(1);
});

test("off his toes, down on his heel", () => {
	// (His heel up as he pushes off, his toes up as he comes down.)
	expect(strollHeel(4.5, 0)).toBeGreaterThan(20);
	expect(strollHeel(4.5, 1)).toBeLessThan(-10);
	expect(strollUp(4.5, 0)).toBe(0);
	expect(strollUp(4.5, 1)).toBeCloseTo(0);
	for (const u of ROUND) {
		expect(strollUp(4.5, u)).toBeLessThan(0.2);
	}
	// The same as he is in the air at either end of the time it is down, and
	// flat in the middle of it.
	expect(strollRoll(0, 650, 4.5, 4.5)).toBeCloseTo(strollHeel(4.5, 1));
	expect(strollRoll(650, 0, 4.5, 4.5)).toBeCloseTo(strollHeel(4.5, 0));
	expect(strollRoll(250, 400, 4.5, 4.5)).toBeCloseTo(0);
});
