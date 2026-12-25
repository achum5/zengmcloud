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
		const passes = [{ t: 1500, other, ms: 700, sooner: 0 }];
		for (const u of [0.1, 0.3, 0.5, 0.7, 0.9]) {
			const { at } = wayFrom({ x: 10, y: MID + 6 }, { next: 4500, u, passes });
			const q = at(1500);
			const d = Math.hypot(q.x - other.x, q.y - other.y);
			expect(d / 0.7).toBeLessThan(60);
			const free = wayFrom({ x: 10, y: MID + 6 }, { next: 4500, u }).at(1500);
			expect(q.y).toBeLessThanOrEqual(free.y + 1e-9);
		}
	});

	test("up to a place out wide, out to it at once; to one inside, only as he gets there", () => {
		const across = (from: number, to: number) => {
			const { at } = laneOn(
				planned,
				0,
				{ x: 10, y: MID + from },
				{ x: 10, y: 0 },
				RIM,
				{
					ahead: 0,
					u: 0.5,
					ball: 8000,
					next: Infinity,
					passes: [],
					place: { P: { x: 38, y: MID + to }, t: 4000 },
				},
				[],
			);
			// (How much of the way across, a third of the way up.)
			for (let t = 0; t < 6000; t += 50) {
				const q = at(t);
				if (q.x >= 10 + 28 / 3) {
					return (q.y - MID - from) / (to - from);
				}
			}
			return Number.NaN;
		};
		expect(across(6, 20)).toBeGreaterThan(0.5);
		expect(across(20, 8)).toBeLessThan(0.3);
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

	describe("where he is to be as the ball comes to 38 ft", () => {
		const place = { P: { x: COURT_W - 24, y: MID - 17 }, t: 4000 };
		const way = (next: number, ball = Infinity) =>
			laneOn(
				planned,
				0,
				{ x: 14, y: MID - 5 },
				{ x: 4, y: -1 },
				RIM,
				{ ahead: 1, u: 0.5, ball, next, passes: [], place },
				[],
			);
		const pace = (at: (t: number) => Pt, t: number) =>
			(at(t + 50).x - at(t - 50).x) / 0.1;

		test("there by then, still running, and on till the floor plays", () => {
			const { at } = way(5200);
			expect(Math.abs(at(4000).x - place.P.x)).toBeLessThan(0.5);
			expect(Math.abs(at(4000).y - place.P.y)).toBeLessThan(5.1);
			// (NBA men 20-26 ft from the baseline then after 12-20 ft/s of it: 13.)
			expect(pace(at, 3900)).toBeGreaterThan(8);
			expect(pace(at, 4100)).toBeGreaterThan(6);
			expect(at(5200).x).toBeGreaterThan(place.P.x + 5);
			expect(at(5200).x).toBeLessThan(COURT_W);
			for (let t = 50; t < 5200; t += 50) {
				expect(pace(at, t)).toBeGreaterThan(-0.5);
				expect(pace(at, t)).toBeLessThan(22);
			}
		});

		test("the floor never plays it: where the director has him by the ball", () => {
			const { at } = way(4000, 6500);
			expect(Math.abs(at(4000).x - place.P.x)).toBeLessThan(0.5);
			for (const t of [6250, 6500, 7000]) {
				expect(at(t).x).toBeCloseTo(planned(t).x, 1);
				expect(at(t).y).toBeCloseTo(planned(t).y, 1);
			}
		});

		// (Off a basket: the whole floor to go, the floor playing it seconds on.)
		const early = (next: number, ball = Infinity, push?: number) =>
			laneOn(
				planned,
				0,
				{ x: -3, y: MID - 5 },
				{ x: 0, y: 0 },
				RIM,
				{
					ahead: 1,
					u: 0.5,
					ball,
					next,
					passes: [],
					place: { P: place.P, t: 6500 },
					early: 0.65,
					push,
				},
				[],
			);

		test("off a basket, out in his lane well before he is up there", () => {
			const { at } = early(8000);
			expect(at(4600).y).toBeLessThan(MID - 13);
			for (let t = 50; t < 8000; t += 50) {
				expect(pace(at, t)).toBeGreaterThan(-0.5);
				expect(pace(at, t)).toBeLessThan(20);
			}
		});

		test("still in it when the floor plays seconds after he is up there", () => {
			const { at } = early(9500);
			for (let t = 6500; t <= 9500; t += 250) {
				expect(at(t).y).toBeLessThan(MID - 13);
			}
		});

		test("off with a push: going at that half a second on, and no lurch", () => {
			const { at } = early(8000, Infinity, 7);
			expect(pace(at, 550)).toBeGreaterThan(6);
			expect(pace(at, 550)).toBeLessThan(10);
			expect(at(500).x).toBeGreaterThan(early(8000).at(500).x + 0.5);
			for (let t = 100; t < 6500; t += 50) {
				expect(Math.abs(pace(at, t + 100) - pace(at, t)) / 0.1).toBeLessThan(
					22,
				);
			}
		});
	});
});
