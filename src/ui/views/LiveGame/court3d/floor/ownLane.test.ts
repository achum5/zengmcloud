import { describe, expect, test } from "vitest";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { type Lane, laneOn } from "./ownLane.ts";

const RIM = 5.25;
const MID = COURT_H / 2;
// The director's: from under the rim up the right side, 15 ft/s, to stop 20 ft
// short of the far baseline, 18 ft off the middle.
const planned = (t: number): Pt => {
	const x = Math.min(COURT_W - 20, 10 + (15 * t) / 1000);
	return { x, y: MID + 18 * Math.min(1, (x - 10) / 30) };
};
const wayFrom = (P: Pt, ball = 8000, laned: Lane[] = []) =>
	laneOn(planned, 0, P, RIM, ball, laned);

describe("up his own side of the floor", () => {
	test("from where he is, on the side he is on, to where the director has him", () => {
		const P = { x: 10, y: MID - 9 };
		const { at, till } = wayFrom(P);
		expect(at(0).y).toBeCloseTo(P.y, 5);
		// (Wide, on his own side of it, by half court.)
		expect(at(1800).y).toBeLessThan(MID - 16);
		expect(till).toBeLessThan(8000);
		expect(at(till + 50)).toEqual(planned(till + 50));
	});

	test("never out of a man's reach across the floor from one moment to the next", () => {
		for (const y of [4, 16, 24, 27, 40, 46]) {
			for (const ball of [900, 2500, 8000]) {
				const { at, till } = wayFrom({ x: 10, y }, ball);
				for (let t = 0; t < till + 200; t += 50) {
					const a = at(t);
					const b = at(t + 50);
					expect(b.y).toBeGreaterThan(0);
					expect(b.y).toBeLessThan(COURT_H);
					if (ball === 8000) {
						expect(Math.abs(b.y - a.y) / 0.05).toBeLessThan(55);
					}
				}
			}
		}
	});

	test("there before the ball is his", () => {
		const { at, till } = wayFrom({ x: 10, y: MID - 9 }, 2500);
		expect(till).toBeLessThanOrEqual(2250);
		expect(at(2300)).toEqual(planned(2300));
	});

	test("two on the one side, one inside the other", () => {
		const laned: Lane[] = [];
		wayFrom({ x: 10, y: MID + 12 }, 8000, laned);
		wayFrom({ x: 14, y: MID + 8 }, 8000, laned);
		// (One well behind has the wide one too.)
		wayFrom({ x: 30, y: MID + 8 }, 8000, laned);
		expect(laned.map((l) => l.side)).toEqual([1, 1, 1]);
		expect(laned[0]!.wide).toBeGreaterThan(15);
		expect(laned[1]!.wide).toBeLessThan(12);
		expect(laned[2]!.wide).toBeGreaterThan(15);
	});
});
