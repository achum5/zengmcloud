import { describe, expect, test } from "vitest";
import { COURT_H, COURT_W, type Pt } from "../geometry.ts";
import { type Lane, laneOff, laneOn, type LanePass } from "./ownLane.ts";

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
		passes = [] as LanePass[],
	} = {},
	laned: Lane[] = [],
) => laneOn(planned, 0, P, V, RIM, { ahead, u, ball, next, passes }, laned);

describe("which lane", () => {
	test("on the side he is on, wider the wider he is and the faster he goes out", () => {
		expect(laneOff(10, 0, 0, 0.5)).toBeGreaterThan(laneOff(2, 0, 0, 0.5) + 4);
		expect(laneOff(3, 6, 0, 0.5)).toBeGreaterThan(laneOff(3, 0, 0, 0.5) + 4);
		// (On his way across to the other side, over there.)
		expect(laneOff(3, -14, 0, 0.5)).toBeLessThan(-5);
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
	test("nothing to play from there: from where he is to where the director has him", () => {
		const P = { x: 10, y: MID - 9 };
		const { at, till } = wayFrom(P);
		expect(at(0).y).toBeCloseTo(P.y, 5);
		// (Over there by half court, no quicker than he can run it.)
		expect(at(2600).y).toBeGreaterThan(MID + 16);
		for (let t = 0; t < till; t += 50) {
			expect(Math.abs(at(t + 50).y - at(t).y) / 0.05).toBeLessThan(32);
		}
		expect(till).toBeLessThan(8000);
		expect(at(till + 50)).toEqual(planned(till + 50));
	});

	test("one the ball gets to him in, in the time it is in the air", () => {
		const other = { x: 12, y: MID - 14 };
		const passes = [{ t: 1500, other, ms: 700 }];
		for (const u of [0.1, 0.3, 0.5, 0.7, 0.9]) {
			const { at } = wayFrom({ x: 10, y: MID + 6 }, { next: 4500, u, passes });
			const q = at(1500);
			const d = Math.hypot(q.x - other.x, q.y - other.y);
			expect(d / 0.7).toBeLessThan(60);
			const free = wayFrom({ x: 10, y: MID + 6 }, { next: 4500, u }).at(1500);
			expect(q.y).toBeLessThanOrEqual(free.y + 1e-9);
		}
	});

	test("the two sides of the floor shared out", () => {
		const right = [4, 8, 12].map((off) => {
			const laned: Lane[] = [];
			for (const d of [0, 3]) {
				wayFrom({ x: 14 + d, y: MID + off + d }, { next: 4500 }, laned);
			}
			return [0.05, 0.2, 0.4, 0.6, 0.8].filter((u) => {
				const third: Lane[] = [...laned];
				wayFrom({ x: 10, y: MID + 2 }, { next: 4500, ahead: 2, u }, third);
				return third.at(-1)!.y > MID;
			}).length;
		});
		const alone = [0.05, 0.2, 0.4, 0.6, 0.8].filter((u) => {
			const only: Lane[] = [];
			wayFrom({ x: 10, y: MID + 2 }, { next: 4500, ahead: 2, u }, only);
			return only[0]!.y > MID;
		}).length;
		for (const n of right) {
			expect(n).toBeLessThan(alone);
		}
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
