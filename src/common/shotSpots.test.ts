import { describe, expect, test } from "vitest";
import {
	chartShots,
	hasShotSpots,
	pickShotSpots,
	withShotsAt,
} from "./shotSpots.ts";

const game = () => [
	{ type: "sub", t: 0, pids: [1], pidsOff: [], clock: 720 },
	{ type: "fgaAtRim", t: 0, pid: 1, clock: 700 },
	{ type: "fgAtRim", t: 0, pid: 1, pidDefense: 9, clock: 700 },
	{ type: "stat", t: 0, pid: 1, s: "pts", amt: 2 },
	{ type: "fgaTp", t: 1, pid: 7, clock: 680, desperation: false },
	{ type: "missTp", t: 1, pid: 7, clock: 680 },
	{ type: "orb", t: 1, pid: 8, clock: 678 },
	{ type: "fgaPutBack", t: 1, pid: 8, clock: 677 },
	{ type: "fgPutBack", t: 1, pid: 8, clock: 677 },
	{ type: "fgaMidRange", t: 0, pid: 2, clock: 650 },
	{ type: "blkMidRange", t: 1, pid: 6, clock: 650 },
	{ type: "fgaTp", t: 0, pid: 3, clock: 0.4, desperation: true },
	{ type: "missTp", t: 0, pid: 3, clock: 0 },
];

describe("shot spots picked at sim time", () => {
	test("every jump shot and drive gets one in its zone; putbacks and heaves don't", () => {
		const ev: any[] = game();
		pickShotSpots(ev, 12);
		const rim = ev[1].spot;
		const three = ev[4].spot;
		const mid = ev[9].spot;
		expect(rim).toBeDefined();
		expect(three).toBeDefined();
		expect(mid).toBeDefined();
		expect(ev[7].spot).toBeUndefined();
		expect(ev[11].spot).toBeUndefined();
		const fromRim = ([d, a]: [number, number]) => Math.hypot(d - 5.25, a - 25);
		expect(fromRim(rim)).toBeLessThan(5);
		expect(fromRim(mid)).toBeGreaterThan(10);
		expect(fromRim(mid)).toBeLessThan(22.6);
		expect(Math.abs(mid[1] - 25)).toBeLessThan(20.9);
		// A three: past the arc, or in a corner.
		expect(fromRim(three) > 23.75 || three[1] < 3 || three[1] > 47).toBe(true);
		for (const s of [rim, three, mid]) {
			expect(s[0]).toBeGreaterThanOrEqual(1.5);
			expect(s[0]).toBeLessThanOrEqual(44);
			expect(s[1]).toBeGreaterThanOrEqual(1.5);
			expect(s[1]).toBeLessThanOrEqual(48.5);
			expect(Math.round(s[0] * 10) / 10).toBe(s[0]);
		}
	});

	test("what shot it is: on every jump shot, and whether one at it was a dunk", () => {
		const ev: any[] = game();
		pickShotSpots(ev, 12);
		expect(ev[1].kind).toBeUndefined();
		expect(["stepBack", "jumper"]).toContain(ev[4].kind);
		expect(["floater", "hook", "fade", "stepBack", "jumper"]).toContain(
			ev[9].kind,
		);
		expect(typeof ev[2].dunk).toBe("boolean");
		expect(typeof ev[8].dunk).toBe("boolean");
		expect(ev[5].dunk).toBeUndefined();
		expect(ev[10].dunk).toBeUndefined();
		const again: any[] = game();
		pickShotSpots(again, 12);
		expect(again).toEqual(ev);
	});

	test("the same game draws the same spots, and none drawn twice", () => {
		const a: any[] = game();
		const b: any[] = game();
		pickShotSpots(a, 33814);
		pickShotSpots(b, 33814);
		expect(a.map((e) => e.spot)).toEqual(b.map((e) => e.spot));
		const before = a.map((e) => e.spot);
		pickShotSpots(a, 1);
		expect(a.map((e) => e.spot)).toEqual(before);
		const c: any[] = game();
		pickShotSpots(c, 33815);
		expect(c[4].spot).not.toEqual(a[4].spot);
	});

	test("the chart: each shot on its side, its result the next line", () => {
		const ev: any[] = game();
		expect(chartShots(ev)).toBeUndefined();
		pickShotSpots(ev, 5);
		expect(hasShotSpots(ev)).toBe(true);
		const shots = chartShots(ev)!;
		expect(shots.map((s) => [s.pid, s.cursor, s.made, s.three])).toEqual([
			[1, 3, true, false],
			[7, 6, false, true],
			[8, 9, true, false],
			[2, 11, false, false],
			[3, 13, false, true],
		]);
		// Home (the sim's team 0) shoots at the right basket, the visitors at
		// the left.
		const home = shots[0]!;
		expect(home.side).toBe(1);
		expect(home.x).toBeCloseTo(94 - ev[1].spot[0], 5);
		expect(home.y).toBeCloseTo(50 - ev[1].spot[1], 5);
		const away = shots[1]!;
		expect(away.side).toBe(0);
		expect(away.x).toBeCloseTo(ev[4].spot[0], 5);
		expect(away.y).toBeCloseTo(ev[4].spot[1], 5);
		// The putback by the visitors' rim; the heave well out.
		expect(shots[2]!.x).toBeLessThan(10);
		expect(94 - shots[4]!.x).toBeGreaterThan(26);
		expect(chartShots(ev)).toEqual(shots);
	});

	test("handed to the 3D court where the chart has them", () => {
		const ev: any[] = game();
		expect(withShotsAt(ev)).toBe(ev);
		pickShotSpots(ev, 9);
		const at = withShotsAt(ev);
		expect(at).not.toBe(ev);
		expect(ev[1].at).toBeUndefined();
		const shots = chartShots(ev)!;
		expect(at[1].at).toEqual({ x: shots[0]!.x, y: shots[0]!.y });
		expect(at[4].at).toEqual({ x: shots[1]!.x, y: shots[1]!.y });
		expect(at[7]).toBe(ev[7]);
		expect(at[11].at).toBeUndefined();
	});

	// A college game's threes from behind the college line (22 ft 1.75 in
	// round the arc, 21 ft 7.875 in in the corners), and not out where a pro
	// three would be; its twos inside it.
	test("a college game's spots fit the college floor", () => {
		const behind = ([d, a]: [number, number]) =>
			d < 5.25 + Math.sqrt(22.146 ** 2 - 21.656 ** 2)
				? Math.abs(a - 25) - 21.656
				: Math.hypot(d - 5.25, a - 25) - 22.146;
		const threes: number[] = [];
		for (let gid = 10_000_000; gid < 10_000_200; gid++) {
			const ev: any[] = game();
			pickShotSpots(ev, gid);
			threes.push(behind(ev[4].spot));
			expect(behind(ev[9].spot)).toBeLessThan(-1);
		}
		for (const b of threes) {
			expect(b).toBeGreaterThan(0.4);
			expect(b).toBeLessThan(3.2);
		}
		threes.sort((a, b) => a - b);
		const median = threes[threes.length >> 1]!;
		// (A pro three's spot, from the college line, would be ~3.4 ft out.)
		expect(median).toBeLessThan(2.6);
	});

	// Who shoots and how it came: a ball handler who can shoot takes his
	// threes from the top, and deeper; a runner who defends, from the corner.
	// Two such men, over the same shots.
	const KEYS = ["spd", "ins", "fg", "tp", "diq", "drb", "pss"];
	const RATED = {
		keys: KEYS,
		of: {
			1: [55, 60, 75, 80, 45, 70, 70],
			2: [70, 35, 45, 45, 65, 35, 35],
		},
	};
	const threes = (era: number, make?: any) => {
		const at: Record<number, { corner: number; out: number[] }> = {
			1: { corner: 0, out: [] },
			2: { corner: 0, out: [] },
		};
		const ev: any[] = Array.from({ length: 6000 }, (_, i) => {
			const pid = 1 + (Math.floor(i / 2) % 2);
			return i % 2 === 0
				? { type: "fgaTp", t: 0, pid, clock: 400 }
				: { type: "missTp", t: 0, pid, clock: 399, ...make };
		});
		pickShotSpots(ev, 77, { ratings: RATED, era });
		for (const e of ev) {
			if (e.spot) {
				const [d, a] = e.spot;
				if (Math.abs(a - 25) > 22 && d < 14) {
					at[e.pid]!.corner += 1 / 1500;
				} else {
					at[e.pid]!.out.push(Math.hypot(d - 5.25, a - 25) - 23.75);
				}
			}
		}
		const mid = (l: number[]) => l.toSorted((a, b) => a - b)[l.length >> 1]!;
		return {
			corner: [at[1]!.corner, at[2]!.corner],
			out: [mid(at[1]!.out), mid(at[2]!.out)],
		};
	};
	test("threes by who takes them, how they came and the era", () => {
		const now = threes(1);
		expect(now.corner[0]!).toBeLessThan(0.2);
		expect(now.corner[1]!).toBeGreaterThan(0.35);
		expect(now.out[0]!).toBeGreaterThan(now.out[1]! + 0.3);
		const own = threes(1, { type: "fgTp" });
		const fed = threes(1, { type: "fgTp", pidAst: 3 });
		expect(own.corner[1]!).toBeLessThan(fed.corner[1]! / 2);
		const then = threes(0.476);
		expect(then.out[0]!).toBeLessThan(now.out[0]! - 0.5);
		expect(then.out[1]!).toBeLessThan(now.out[1]! - 0.3);
	});
});
