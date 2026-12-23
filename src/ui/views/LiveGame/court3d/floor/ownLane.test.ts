import { describe, expect, test } from "vitest";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { type Lane, laneOff, laneOn } from "./ownLane.ts";

const RIM = 5.25;
const MID = COURT_H / 2;
// The director's: from under the rim up the right side, 15 ft/s, to stop 20 ft
// short of the far baseline, 18 ft off the middle.
const planned = (t: number): Pt => {
	const x = Math.min(COURT_W - 20, 10 + (15 * t) / 1000);
	return { x, y: MID + 18 * Math.min(1, (x - 10) / 30) };
};
const wayFrom = (
	P: Pt,
	{
		V = { x: 10, y: 0 },
		ahead = 0 as number | "ball",
		u = 0.5,
		ball = 8000,
		next = Infinity,
	} = {},
	laned: Lane[] = [],
) => laneOn(planned, 0, P, V, RIM, { ahead, u, ball, next }, laned);

describe("which lane", () => {
	test("on the side he is on, wider the wider he is and the faster he goes out", () => {
		expect(laneOff(12, 0, 0, 0.5)).toBeGreaterThan(laneOff(6, 0, 0, 0.5) + 4);
		expect(laneOff(6, 5, 0, 0.5)).toBeGreaterThan(laneOff(6, 0, 0, 0.5) + 4);
		// (On his way across to the other side, over there.)
		expect(laneOff(3, -8, 0, 0.5)).toBeLessThan(-5);
	});

	test("the first men up it out wide, the last up the middle", () => {
		expect(laneOff(7, 0, 0, 0.5)).toBeGreaterThan(laneOff(7, 0, 3, 0.5) + 3);
	});

	test("the same whichever side he starts on, and never off the floor", () => {
		for (const ahead of [0, 1, 2, 3, "ball"] as const) {
			for (const off of [-20, -6, 6, 12, 24]) {
				for (const v of [-12, 0, 12]) {
					for (const u of [0, 0.3, 0.9, 1]) {
						const y = laneOff(off, v, ahead, u);
						expect(Math.abs(y)).toBeLessThan(MID);
						expect(laneOff(-off, -v, ahead, 1 - u)).toBeCloseTo(-y, 5);
					}
				}
			}
		}
	});
});

describe("up his own lane", () => {
	test("from where he is, on the side he is on, to where the director has him", () => {
		const P = { x: 10, y: MID - 9 };
		const { at, till } = wayFrom(P);
		expect(at(0).y).toBeCloseTo(P.y, 5);
		expect(at(800).y).toBeLessThan(P.y - 1);
		// (34 ft over from there: on his way back in time to run it.)
		for (let t = 0; t < till; t += 50) {
			expect(Math.abs(at(t + 50).y - at(t).y) / 0.05).toBeLessThan(25);
		}
		expect(till).toBeLessThan(8000);
		expect(at(till + 50)).toEqual(planned(till + 50));
	});

	test("the floor's from there: in his lane on over half court till it is", () => {
		const { at, till } = wayFrom({ x: 10, y: MID - 9 }, { next: 4000 });
		const half = at(2800);
		expect(half.y).toBeLessThan(MID - 12);
		for (let t = 2800; t <= 4000; t += 100) {
			expect(at(t).y).toBeCloseTo(half.y, 5);
		}
		expect(at(till)).toEqual(planned(till));
		// (Back over no quicker than a man runs, if it never is.)
		for (let t = 4000; t < till; t += 50) {
			expect(Math.abs(at(t + 50).y - at(t).y) / 0.05).toBeLessThan(21);
		}
	});

	test("never out of a man's reach across the floor from one moment to the next", () => {
		for (const y of [4, 16, 24, 27, 40, 46]) {
			for (const ball of [900, 2500, 8000]) {
				const { at, till } = wayFrom({ x: 10, y }, { ball });
				for (let t = 0; t < till + 200; t += 50) {
					const a = at(t);
					const b = at(t + 50);
					expect(b.y).toBeGreaterThan(0);
					expect(b.y).toBeLessThan(COURT_H);
					if (ball === 8000) {
						expect(Math.abs(b.y - a.y) / 0.05).toBeLessThan(40);
					}
				}
			}
		}
	});

	test("there before the ball is his", () => {
		const { at, till } = wayFrom({ x: 10, y: MID - 9 }, { ball: 2500 });
		expect(till).toBeLessThanOrEqual(2250);
		expect(at(2300)).toEqual(planned(2300));
	});

	test("clear of everybody gone already, all the way up it", () => {
		const laned: Lane[] = [];
		const ways = [MID + 12, MID + 9, MID + 6].map(
			(y) => wayFrom({ x: 10, y }, { next: 4500 }, laned).at,
		);
		expect(laned).toHaveLength(3);
		for (let t = 2500; t <= 4500; t += 250) {
			for (const [i, a] of ways.entries()) {
				for (const b of ways.slice(i + 1)) {
					expect(Math.abs(a(t).y - b(t).y)).toBeGreaterThan(4);
				}
			}
		}
	});
});
