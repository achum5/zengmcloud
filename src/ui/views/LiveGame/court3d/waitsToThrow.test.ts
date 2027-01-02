import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { waitsToThrow } from "./waitsToThrow.ts";

// Out of the net with it, over the end line at so many feet a second, and in to
// the next man (see waitsToThrow.ts).
const man = (pid: number, x: number): Track => ({
	pid,
	team: 0,
	start: { x, y: 20 },
	moves: [],
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
const THROWN = 3000;
const game = (overAt: number) => {
	const by = man(1, 4);
	by.moves = [
		{
			t0: 1500,
			t1: overAt + 1000,
			from: by.start,
			to: { x: -2.5, y: 20 },
			anim: "run",
		},
	];
	by.acts = [{ t0: THROWN - 260, t1: THROWN + 180, anim: "passOverhead" }];
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 1200, pid: 1, style: "hold" },
		{ kind: "fly", t0: THROWN, t1: 3500, from: { pid: 1 }, to: { pid: 2 } },
		{ kind: "hold", t0: 3500, pid: 2, style: "hold" },
		{ kind: "hold", t0: 4500, pid: 2, style: "dribble" },
	];
	const tl = {
		tracks: new Map([by, man(2, 20)].map((t) => [t.pid, t])),
		ball,
		fx: [],
		cuts: [],
		beats: [
			{
				type: "fgAtRim",
				actionStart: 1000,
				preStart: 1000,
				end: 1000,
				i: 0,
			},
		],
		end: 9000,
	} as unknown as CourtTimeline;
	return { tl, by };
};
const thrownAt = (tl: CourtTimeline) =>
	tl.ball.find((s) => s.kind === "fly" && "pid" in s.from)!.t0;

describe("3D: the throw in", () => {
	test("waits till he is out there with it", () => {
		const { tl, by } = game(2600);
		assert.isAbove(floorSpotOf(by, THROWN)!.x, -1.9);
		assert.strictEqual(waitsToThrow(tl), 1);
		const t = thrownAt(tl);
		assert.isAbove(t, THROWN);
		assert.isAtMost(t, THROWN + 900);
		assert.isBelow(floorSpotOf(by, t)!.x, -1.9);
		// (His arms with it; and on time again by the time it is dribbled.)
		assert.closeTo(by.acts[0]!.t0 - (THROWN - 260), t - THROWN, 1e-6);
		assert.strictEqual(tl.ball.at(-1)!.t0, 4500);
	});

	test("goes when it was to go if he is", () => {
		const { tl } = game(1200);
		assert.strictEqual(waitsToThrow(tl), 0);
		assert.strictEqual(thrownAt(tl), THROWN);
	});

	test("a pass up the floor from well in off the line waits for nothing", () => {
		const { tl, by } = game(2600);
		by.start = { x: 20, y: 25 };
		by.moves = [
			{
				t0: 1500,
				t1: 6000,
				from: by.start,
				to: { x: 40, y: 5 },
				anim: "run",
			},
		];
		assert.strictEqual(waitsToThrow(tl), 0);
		assert.strictEqual(thrownAt(tl), THROWN);
	});

	test("a crossover after it keeps the whole of its bounce", () => {
		const { tl } = game(2600);
		tl.ball = [
			...tl.ball.slice(0, 2),
			{ kind: "hold", t0: 3500, pid: 2, style: "dribble", hand: "R" },
			{
				kind: "hold",
				t0: 3660,
				pid: 2,
				style: "cross",
				hand: "R",
				move: "front",
			},
			{ kind: "hold", t0: 4130, pid: 2, style: "dribble", hand: "L" },
			{ kind: "hold", t0: 6000, pid: 2, style: "hold" },
		];
		assert.strictEqual(waitsToThrow(tl), 1);
		const k = tl.ball.findIndex(
			(s) => s.kind === "hold" && s.style === "cross",
		);
		assert.isAbove(tl.ball[k]!.t0, 3660);
		assert.isAtLeast(tl.ball[k + 1]!.t0 - tl.ball[k]!.t0, 470 - 1e-6);
	});
});
