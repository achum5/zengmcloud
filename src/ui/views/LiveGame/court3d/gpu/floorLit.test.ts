import { assert, describe, test } from "vitest";
import { FLOOR_EDGE } from "../arena.ts";
import { floorRing } from "../floorAround.ts";
import { aroundStrip } from "./floorLit.ts";

type P = { x: number; y: number };
const area = (a: P, b: P, c: P) =>
	Math.abs((b.x - a.x) * (c.y - a.y) - (c.x - a.x) * (b.y - a.y)) / 2;
const stripArea = (pts: P[]) => {
	let sum = 0;
	for (let i = 2; i < pts.length; i++) {
		sum += area(pts[i - 2]!, pts[i - 1]!, pts[i]!);
	}
	return sum;
};
const ringArea = (pts: P[]) => {
	let sum = 0;
	for (const [i, p] of pts.entries()) {
		const q = pts[(i + 1) % pts.length]!;
		sum += p.x * q.y - q.x * p.y;
	}
	return Math.abs(sum) / 2;
};

describe("the floor round the court", () => {
	const hole = { x0: -2, y0: -2, x1: 96, y1: 52 };
	for (const corner of [0, 12]) {
		test(`all of it but what the court covers, once (corner ${corner})`, () => {
			const { pts, fan } = aroundStrip(corner, hole);
			assert(!fan);
			const all = ringArea(floorRing(FLOOR_EDGE, corner));
			const court = (hole.x1 - hole.x0) * (hole.y1 - hole.y0);
			assert.approximately(stripArea(pts), all - court, all * 0.001);
		});
	}
	test("all of it with no court's picture on it yet", () => {
		assert(aroundStrip(0, undefined).fan);
	});
});
