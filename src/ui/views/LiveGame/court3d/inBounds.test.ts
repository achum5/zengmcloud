import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalBall, floorSpotOf } from "./evaluate.ts";
import { COURT_W, type Pt } from "./geometry.ts";
import { keepInBounds } from "./inBounds.ts";
import { noCarry } from "./noCarry.ts";
import { bodyFor } from "./directorTesting.ts";

const track = (pid: number, team: 0 | 1, legs: [number, number, Pt, Pt][]) =>
	({
		pid,
		team,
		start: legs[0]?.[2] ?? { x: 47, y: 25 },
		moves: legs.map(([t0, t1, from, to]) => ({
			t0,
			t1,
			from,
			to,
			anim: "walk",
		})),
		acts: [],
		arms: [],
		faces: [],
		looks: [],
		shown: [[0, true]],
	}) as Track;

const timeline = (
	tracks: Track[],
	ball: BallSeg[],
	beats: [string, number][] = [],
): CourtTimeline =>
	({
		tracks: new Map(tracks.map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: beats.map(([type, at], i) => ({
			i,
			type,
			preStart: at - 500,
			actionStart: at,
			end: at + 500,
		})),
		poss: [[0, 0]],
		cuts: [],
		shots: [],
		tension: [],
		fast: [],
		end: 20_000,
	}) as CourtTimeline;

// Off the boards at the right-hand rim, walked on out past the baseline with
// it and thrown back out to a mate (Alex 2026-12-09).
const walkedOut = (beats: [string, number][] = [["orb", 1500]]) => {
	const reb = track(1, 0, [
		[0, 1, { x: 88, y: 30 }, { x: 88, y: 30 }],
		[2000, 4000, { x: 88, y: 30 }, { x: 96, y: 31 }],
		[4500, 6000, { x: 96, y: 31 }, { x: 85, y: 35 }],
	]);
	const mate = track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]);
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
		{
			kind: "fly",
			t0: 4200,
			t1: 4800,
			from: { pid: 1 },
			to: { pid: 2 },
		} as BallSeg,
		{ kind: "hold", t0: 4800, pid: 2, style: "hold" },
	];
	return { reb, tl: timeline([reb, mate], ball, beats) };
};

describe("both feet in with it", () => {
	test("a man walking out over the baseline with it is kept in", () => {
		const { reb, tl } = walkedOut();
		assert.strictEqual(keepInBounds(tl), 1);
		let P = floorSpotOf(reb, 0)!;
		for (let t = 0; t <= 7000; t += 25) {
			const Q = floorSpotOf(reb, t)!;
			if (t >= 1500 && t <= 4200) {
				assert.isAtMost(Q.x, COURT_W - 1.15, `${t}`);
			}
			// (Eased, never jumped: no quicker than a sprint.)
			assert.isBelow(Math.hypot(Q.x - P.x, Q.y - P.y) / 0.025, 25, `${t}`);
			P = Q;
		}
		// (As he was before it, and where he goes after.)
		assert.closeTo(floorSpotOf(reb, 1000)!.x, 88, 0.05);
		assert.closeTo(floorSpotOf(reb, 7000)!.x, 85, 0.05);
	});

	// Kept in, the steps he takes with it are counted (see noCarry.ts): he
	// puts it down - not walked with it, as an inbounder out there would.
	test("kept in, he dribbles it", () => {
		const { tl } = walkedOut();
		keepInBounds(tl);
		noCarry(tl);
		assert.isTrue(
			tl.ball.some(
				(s) => s.kind === "hold" && s.pid === 1 && s.style === "dribble",
			),
		);
	});

	// On his dribble, along the sideline and over it: the ball down on the
	// floor inside it, every bounce.
	test("a man dribbling over the sideline is kept in, the ball too", () => {
		const man = track(1, 0, [
			[0, 1, { x: 60, y: 44 }, { x: 60, y: 44 }],
			[2000, 4500, { x: 60, y: 44 }, { x: 75, y: 50.8 }],
			[4500, 6000, { x: 75, y: 50.8 }, { x: 78, y: 40 }],
		]);
		const mate = track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]);
		const tl = timeline(
			[man, mate],
			[
				{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
				{
					kind: "hold",
					t0: 1800,
					pid: 1,
					style: "dribble",
					hand: "R",
					rate: 2,
				},
				{ kind: "hold", t0: 4600, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 4900,
					t1: 5400,
					from: { pid: 1 },
					to: { pid: 2 },
				} as BallSeg,
				{ kind: "hold", t0: 5400, pid: 2, style: "hold" },
			],
			[["drb", 1500]],
		);
		assert.strictEqual(keepInBounds(tl), 1);
		let bounces = 0;
		for (let t = 1800; t < 4600; t += 10) {
			const B = evalBall(tl, t, bodyFor);
			assert.isAtMost(floorSpotOf(man, t)!.y, 50 - 1.15, `${t}`);
			if (B.z < 0.6) {
				bounces += 1;
				assert.isAtMost(B.y, 50 - 0.4, `${t}`);
			}
		}
		assert.isAbove(bounces, 0);
	});

	test("an inbounder out there with it is left alone", () => {
		const thrower = track(1, 0, [
			[0, 1, { x: 95.5, y: 30 }, { x: 95.5, y: 30 }],
			[2000, 3000, { x: 95.5, y: 30 }, { x: 95.5, y: 33 }],
		]);
		const mate = track(2, 0, [[0, 1, { x: 80, y: 30 }, { x: 80, y: 30 }]]);
		const tl = timeline(
			[thrower, mate],
			[
				{ kind: "hold", t0: 1500, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 3500,
					t1: 4000,
					from: { pid: 1 },
					to: { pid: 2 },
				} as BallSeg,
				{ kind: "hold", t0: 4000, pid: 2, style: "hold" },
			],
			[["fgMade", 1000]],
		);
		const was = structuredClone(thrower.moves);
		assert.strictEqual(keepInBounds(tl), 0);
		assert.deepStrictEqual(thrower.moves, was);
	});

	// Stepped out on the line, as the game has it: out of bounds, called.
	test("a man the whistle goes on with it is left alone", () => {
		const { reb, tl } = walkedOut([
			["orb", 1500],
			["tov", 3600],
		]);
		const was = structuredClone(reb.moves);
		assert.strictEqual(keepInBounds(tl), 0);
		assert.deepStrictEqual(reb.moves, was);
	});
});
