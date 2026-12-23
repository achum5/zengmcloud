import { describe, expect, it } from "vitest";
import type { PlayerState } from "./evaluate.ts";
import {
	APART_EVERY,
	joinPoseBeat,
	makeShown,
	turnBetween,
} from "./poseBeat.ts";
import type { Moment } from "./scene.ts";

const FRAME = 1000 / 60;
const man = (pid: number, x: number, yaw = 0) =>
	({ pid, team: 0, shown: true, x, y: 10, z: 0, yaw }) as PlayerState;
// A man running at so many feet a ms, the ball with him.
const run = (asked: number[]) => (t: number) => {
	asked.push(t);
	return {
		moment: {
			t,
			players: [man(1, t * 0.02), man(2, 30)],
			ball: { x: t * 0.02, y: 10, z: 3 },
		},
		works: undefined,
		crew: [man(-1, t * 0.01)],
	};
};

describe("how often a game's men are worked out", () => {
	const frames = (beats: ReturnType<typeof joinPoseBeat>[], n: number) => {
		const out: ReturnType<(typeof beats)[number]["at"]>[][] = [];
		for (let i = 0; i < n; i++) {
			out.push(beats.map((b) => b.at(1000 + i * FRAME)));
		}
		return out;
	};

	it("is every frame on a computer, for a game on its own", () => {
		const beat = joinPoseBeat(false);
		expect(frames([beat], 5).every(([a]) => a!.every === 1)).toBe(true);
		beat.leave();
	});

	it("is every other on a phone, its two halves apart", () => {
		const beat = joinPoseBeat(true);
		expect(
			frames([beat], 5).every(([a]) => a!.every === APART_EVERY && a!.apart),
		).toBe(true);
		beat.leave();
	});

	it("is every other frame for each of two on a phone, in turns", () => {
		const beats = [joinPoseBeat(true), joinPoseBeat(true)];
		const later = frames(beats, 8).slice(2);
		for (const [i, [a, b]] of later.entries()) {
			expect(a!.every).toBe(2);
			expect(b!.every).toBe(2);
			expect(a!.turn).not.toBe(b!.turn);
			if (i > 0) {
				expect(a!.turn).not.toBe(later[i - 1]![0]!.turn);
			}
		}
		for (const b of beats) {
			b.leave();
		}
	});

	it("is every frame on a computer till all of them are too much for it", () => {
		const beats = [joinPoseBeat(false), joinPoseBeat(false)];
		const go = (n: number, ms: number, from: number) => {
			let every = 0;
			for (let i = 0; i < n; i++) {
				for (const b of beats) {
					every = b.at(from + i * FRAME).every;
				}
				for (const b of beats) {
					b.worked(ms);
				}
			}
			return every;
		};
		expect(go(200, 3, 50_000)).toBe(1);
		expect(go(400, 8, 50_000 + 200 * FRAME)).toBe(2);
		// (And stays so: lighter for it, it would be back and forth.)
		expect(go(400, 2, 50_000 + 600 * FRAME)).toBe(2);
		expect(beats[0]!.others()).toBe(2);
		for (const b of beats) {
			b.leave();
		}
	});

	it("has its two halves apart again once the others are gone", () => {
		const beats = [joinPoseBeat(true), joinPoseBeat(true)];
		expect(
			frames(beats, 4)
				.at(-1)!
				.some((b) => b.apart),
		).toBe(false);
		beats[1]!.leave();
		expect(beats[0]!.at(1000 + 60 * FRAME).apart).toBe(true);
		beats[0]!.leave();
	});
});

describe("between two moments", () => {
	it("shows a man where he is each frame, worked out every other", () => {
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const work = run(asked);
		const seen: number[] = [];
		const n = 20;
		for (let i = 0; i < n; i++) {
			const at = 1000 + i * FRAME;
			const b = shown.show(
				at,
				i === 0 ? 0 : FRAME,
				{ every: 2, turn: i % 2 === 0, cold: i === 0 },
				work,
			);
			expect(b.moment.t).toBe(at);
			expect(b.moment.players[0]!.x).toBeCloseTo(at * 0.02, 6);
			expect(b.moment.ball.x).toBeCloseTo(at * 0.02, 6);
			expect(b.crew[0]!.x).toBeCloseTo(at * 0.01, 6);
			seen.push(b.part);
		}
		expect(asked.length).toBeLessThanOrEqual(n / 2 + 2);
		// (On his way on the one frame, there on the next.)
		expect(seen.slice(4).filter((p) => p < 1).length).toBeGreaterThan(6);
	});

	it("poses him as what he is on his way to, a man stood still as he is", () => {
		const shown = makeShown<undefined>();
		const work = run([]);
		const how = { every: 2, cold: false };
		shown.show(0, 0, { ...how, turn: true }, work);
		const a = shown.show(FRAME, FRAME, { ...how, turn: true }, work);
		const b = shown.show(2 * FRAME, FRAME, { ...how, turn: false }, work);
		expect(a.part).toBeCloseTo(0.5, 6);
		expect(a.moment.players[0]!.next).toBe(b.moment.players[0]);
		expect(a.moment.players[1]!.next).toBeUndefined();
		expect(b.moment.players[0]!.next).toBeUndefined();
		expect(a.n).toBe(b.n);
	});

	it("is the moment itself just after a cut, held still, or each frame's", () => {
		for (const how of [
			{ every: 2, turn: true, cold: true },
			{ every: 1, turn: true, cold: false },
		]) {
			const asked: number[] = [];
			const shown = makeShown<undefined>();
			const work = run(asked);
			for (let i = 0; i < 4; i++) {
				expect(shown.show(i * FRAME, FRAME, how, work).part).toBe(1);
			}
			expect(asked).toEqual([0, 1, 2, 3].map((i) => i * FRAME));
		}
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const how = { every: 2, turn: false, cold: false };
		shown.show(50, 0, how, run(asked));
		shown.show(50, 0, how, run(asked));
		expect(asked).toEqual([50, 50]);
	});

	it("does not work one out twice for frames unevenly spaced", () => {
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const work = run(asked);
		let at = 0;
		for (let i = 0; i < 40; i++) {
			const step = i % 3 === 0 ? 16 : 17;
			at += step;
			const b = shown.show(
				at,
				step,
				{ every: 2, turn: i % 2 === 0, cold: false },
				work,
			);
			expect(Math.abs(b.moment.players[0]!.x - at * 0.02)).toBeLessThan(0.03);
		}
		expect(asked.length).toBeLessThanOrEqual(22);
	});

	it("puts a man who is somewhere else altogether straight there", () => {
		const shown = makeShown<undefined>();
		let k = 0;
		const work = (t: number) => {
			k += 1;
			return {
				moment: { t, players: [man(1, k * 20)], ball: { x: 0, y: 0, z: 0 } },
				works: undefined,
				crew: [],
			};
		};
		const how = { every: 2, cold: false };
		shown.show(0, 0, { ...how, turn: true }, work);
		const b = shown.show(FRAME, FRAME, { ...how, turn: true }, work);
		expect(b.moment.players[0]!.x).toBe(40);
	});
});

describe("one game on a phone, its two halves on a frame each", () => {
	const how = { every: APART_EVERY, turn: true, cold: false, apart: true };

	it("works them out on the one frame and has them to pose on the next", () => {
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const work = run(asked);
		shown.show(0, 0, { ...how, cold: true }, work);
		// (Which one is on its way to on each frame, and whether it was worked
		// out on it.)
		const was: { n: number; worked: boolean; part: number }[] = [];
		for (let i = 1; i <= 24; i++) {
			const had = asked.length;
			const b = shown.show(i * FRAME, FRAME, how, work);
			was.push({ n: b.n, worked: asked.length > had, part: b.part });
			expect(b.moment.players[0]!.x).toBeCloseTo(i * FRAME * 0.02, 6);
		}
		const late = was.slice(6);
		for (const [i, f] of late.entries()) {
			const fresh = i > 0 && f.n !== late[i - 1]!.n;
			// (New to pose: nobody worked out on that frame.)
			expect(fresh && f.worked).toBe(false);
			if (i > 0) {
				expect(f.worked).not.toBe(late[i - 1]!.worked);
			}
		}
	});

	it("works each one out while the game is run through quick, then not", () => {
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const work = run(asked);
		let at = 0;
		const go = (n: number, step: number) => {
			const had = asked.length;
			for (let i = 0; i < n; i++) {
				at += step;
				const b = shown.show(at, step, how, work);
				expect(b.moment.players[0]!.x).toBeCloseTo(at * 0.02, 6);
			}
			return asked.length - had;
		};
		shown.show(0, 0, { ...how, cold: true }, work);
		go(10, 60);
		expect(go(20, 60)).toBe(20);
		go(10, FRAME);
		expect(go(20, FRAME)).toBeLessThanOrEqual(11);
	});

	it("is no more work for frames unevenly spaced, or one come late", () => {
		const asked: number[] = [];
		const shown = makeShown<undefined>();
		const work = run(asked);
		let at = 0;
		for (let i = 0; i < 60; i++) {
			const step = i % 20 === 19 ? 2 * FRAME : i % 3 === 0 ? 16 : 17;
			at += step;
			const b = shown.show(at, step, how, work);
			expect(Math.abs(b.moment.players[0]!.x - at * 0.02)).toBeLessThan(0.05);
		}
		expect(asked.length).toBeLessThanOrEqual(38);
	});

	it("has the ball where it is itself, not across the corners of its path", () => {
		const shown = makeShown<undefined>();
		const bounce = (t: number) => Math.abs(Math.sin(t / 60)) * 3;
		const work = (t: number) => ({
			moment: {
				t,
				players: [man(1, t * 0.02)],
				ball: { x: 0, y: 0, z: bounce(t) },
			},
			works: undefined,
			crew: [],
			ballAlone: (at: number) =>
				({ x: 0, y: 0, z: bounce(at) }) as Moment["ball"],
		});
		for (let i = 0; i < 40; i++) {
			const b = shown.show(i * FRAME, i === 0 ? 0 : FRAME, how, work);
			expect(b.moment.ball.z).toBeCloseTo(bounce(i * FRAME), 6);
		}
	});
});

describe("turnBetween", () => {
	it("goes the short way round", () => {
		expect(turnBetween(3, -3, 0.5)).toBeCloseTo(Math.PI, 6);
		expect(turnBetween(0.2, 0.4, 0.5)).toBeCloseTo(0.3, 6);
	});
});
