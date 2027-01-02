import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalBall, runSpotOf } from "./evaluate.ts";
import { noCarry } from "./noCarry.ts";
import type { Pt } from "./geometry.ts";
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
			anim: "run",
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

// The stretches he has it in his hands, the ball live: from each to when it
// leaves them.
const holds = (tl: CourtTimeline, pid: number) =>
	tl.ball.flatMap((s, j) =>
		s.kind === "hold" && s.pid === pid && s.style === "hold"
			? [[s.t0, tl.ball[j + 1]?.t0 ?? tl.end] as const]
			: [],
	);
const ranIn = (tr: Track, t0: number, t1: number) => {
	let d = 0;
	let P = runSpotOf(tr, t0);
	for (let t = t0 + 50; t <= t1; t += 50) {
		const Q = runSpotOf(tr, t);
		d += Math.hypot(Q.x - P.x, Q.y - P.y);
		P = Q;
	}
	return d;
};

describe("no walking with it", () => {
	// Off the boards and away up the floor with it: down on the floor a step
	// on, not carried the length of it.
	test("a rebounder running it up dribbles it", () => {
		const reb = track(1, 0, [[2000, 5000, { x: 10, y: 25 }, { x: 55, y: 25 }]]);
		const mate = track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]);
		const tl = timeline(
			[reb, mate],
			[
				{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 5000,
					t1: 5600,
					from: { pid: 1 },
					to: { pid: 2 },
				} as BallSeg,
				{ kind: "hold", t0: 5600, pid: 2, style: "hold" },
			],
			[["drb", 2000]],
		);
		noCarry(tl);
		const dribbled = tl.ball.filter(
			(s) => s.kind === "hold" && s.pid === 1 && s.style === "dribble",
		);
		assert.strictEqual(dribbled.length, 1);
		for (const [a, z] of holds(tl, 1)) {
			// (Held: the gather and his two steps - a few feet, not the floor.)
			assert.isBelow(ranIn(reb, a, z), 12, `${a}-${z}`);
		}
		// (Still his, all the way up.)
		const B = evalBall(tl, 3500, bodyFor);
		assert.strictEqual(B.holder, 1);
	});

	// Caught stood and thrown on from there: nothing to put down - set on
	// his pivot foot from the catch.
	test("a man stood with it is left alone", () => {
		const still = track(1, 0, [[0, 1, { x: 60, y: 25 }, { x: 60, y: 25 }]]);
		const mate = track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: 4000,
				t1: 4500,
				from: { pid: 1 },
				to: { pid: 2 },
			} as BallSeg,
			{ kind: "hold", t0: 4500, pid: 2, style: "hold" },
		];
		const tl = timeline([still, mate], structuredClone(ball));
		noCarry(tl);
		assert.deepStrictEqual(tl.ball, [
			{ ...ball[0]!, steps: 1, set: 2000 },
			...ball.slice(1),
		]);
	});

	// Stood with it, he walks off: on his pivot foot no further than a
	// stride - so he has it on the floor as he sets off, not walked with
	// first (however few steps the walk takes).
	test("stood with it, he walks off on the dribble", () => {
		const han = track(1, 0, [
			[0, 2600, { x: 60, y: 25 }, { x: 60, y: 25 }],
			[2600, 3400, { x: 60, y: 25 }, { x: 63, y: 25 }],
		]);
		const mate = track(2, 0, [[0, 1, { x: 80, y: 20 }, { x: 80, y: 20 }]]);
		const tl = timeline(
			[han, mate],
			[
				{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
				{ kind: "hold", t0: 3400, pid: 1, style: "dribble", hand: "R" },
			],
		);
		noCarry(tl);
		const down = tl.ball.find(
			(s) => s.kind === "hold" && s.style === "dribble" && s.t0 < 3400,
		);
		assert.isDefined(down);
		assert.isAtMost(down!.t0, 2700);
		assert.isAtLeast(down!.t0, 2150);
		// (Set on his pivot foot from the catch till then.)
		assert.strictEqual((tl.ball[0] as { set?: number }).set, 2000);
	});

	// Off his own dribble he takes it into his hands at the top of a bounce,
	// not halfway down to the floor: at the top before, or the one after if
	// it was nearly back up.
	test("picked up on the beat", () => {
		for (const [up, at] of [
			[2200, 2000],
			[2400, 2500],
		] as const) {
			const han = track(1, 0, [[0, 1, { x: 60, y: 25 }, { x: 60, y: 25 }]]);
			const mate = track(2, 0, [[0, 1, { x: 80, y: 20 }, { x: 80, y: 20 }]]);
			const tl = timeline(
				[han, mate],
				[
					{
						kind: "hold",
						t0: 1000,
						pid: 1,
						style: "dribble",
						hand: "R",
						rate: 2,
					},
					{ kind: "hold", t0: up, pid: 1, style: "hold" },
					{
						kind: "fly",
						t0: 3500,
						t1: 4000,
						from: { pid: 1 },
						to: { pid: 2 },
					} as BallSeg,
					{ kind: "hold", t0: 4000, pid: 2, style: "hold" },
				],
			);
			noCarry(tl);
			const [h] = holds(tl, 1);
			assert.strictEqual(h?.[0], at, `${up}`);
		}
	});

	// Off his own dribble he picks it up no sooner than two steps out from
	// the throw - kept on the floor till then.
	test("off the dribble, picked up two steps from the throw", () => {
		const han = track(1, 0, [[1000, 5000, { x: 30, y: 25 }, { x: 70, y: 25 }]]);
		const mate = track(2, 0, [[0, 1, { x: 80, y: 20 }, { x: 80, y: 20 }]]);
		const tl = timeline(
			[han, mate],
			[
				{ kind: "hold", t0: 1000, pid: 1, style: "dribble", hand: "R" },
				{ kind: "hold", t0: 2500, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 5000,
					t1: 5500,
					from: { pid: 1 },
					to: { pid: 2 },
				} as BallSeg,
				{ kind: "hold", t0: 5500, pid: 2, style: "hold" },
			],
		);
		noCarry(tl);
		const [h] = holds(tl, 1);
		assert.isDefined(h);
		assert.isAbove(h![0], 2500);
		assert.isBelow(ranIn(han, h![0], h![1]), 12);
	});

	// On the go he bounces it till he goes into what he does with it, and has it in his
	// hands then off a bounce as long as the rest or a bit longer or shorter - a layup or a
	// pass, and wherever in a beat of his that is.
	test("the last of his dribble brings it up as he goes into it", () => {
		for (const [anim, to] of [
			["layup", { x: 88.75, y: 25, z: 10 }],
			["passOverhead", { pid: 2 }],
		] as const) {
			for (const into of [3000, 3100, 3250, 3350, 3450]) {
				const han = track(1, 0, [
					[1000, 4000, { x: 55, y: 25 }, { x: 86, y: 25 }],
				]);
				han.acts.push({ t0: into, t1: into + 900, anim });
				const mate = track(2, 0, [[0, 1, { x: 40, y: 20 }, { x: 40, y: 20 }]]);
				const tl = timeline(
					[han, mate],
					[
						{
							kind: "hold",
							t0: 1000,
							pid: 1,
							style: "dribble",
							hand: "R",
							rate: 2,
						},
						{ kind: "hold", t0: 3000, pid: 1, style: "hold" },
						{
							kind: "fly",
							t0: into + 600,
							t1: into + 1200,
							from: { pid: 1 },
							to,
						} as BallSeg,
					],
				);
				noCarry(tl);
				const [h] = holds(tl, 1);
				assert.isAtMost(Math.abs(h![0] - into), 70, `${anim} ${into}`);
				// (Whole bounces, all the way.)
				let at = 1000;
				for (const s of tl.ball) {
					if (s.kind === "hold" && s.pid === 1 && s.style === "dribble") {
						assert.approximately(s.t0, at, 1);
						const till = tl.ball[tl.ball.indexOf(s) + 1]!.t0;
						const beats = ((till - s.t0) * s.rate!) / 1000;
						assert.approximately(beats, Math.round(beats), 0.01);
						assert.isAbove(s.rate!, 1.4);
						assert.isBelow(s.rate!, 2.9);
						at = till;
					}
				}
			}
		}
	});

	// Taking it across in the last bounce before he goes up, he does: the ball
	// comes up in the other hand - not that move undone, and it on the side it
	// was leaving.
	test("across in his last bounce, he goes up with it in the other hand", () => {
		for (const into of [3100, 3250, 3450]) {
			const han = track(1, 0, [
				[1000, 4000, { x: 55, y: 25 }, { x: 86, y: 25 }],
			]);
			han.acts.push({ t0: into, t1: into + 900, anim: "layup" });
			const tl = timeline(
				[han],
				[
					{
						kind: "hold",
						t0: 1000,
						pid: 1,
						style: "dribble",
						hand: "R",
						rate: 2,
					},
					{
						kind: "hold",
						t0: 2500,
						pid: 1,
						style: "cross",
						hand: "R",
						move: "legs",
						rate: 2,
					},
					{ kind: "hold", t0: 3000, pid: 1, style: "hold" },
					{
						kind: "fly",
						t0: into + 600,
						t1: into + 1200,
						from: { pid: 1 },
						to: { x: 88.75, y: 25, z: 10 },
					} as BallSeg,
				],
			);
			noCarry(tl);
			const [h] = holds(tl, 1);
			assert.isAtMost(Math.abs(h![0] - into), 70, `${into}`);
			let hand = "R";
			let crossed = 0;
			tl.ball.forEach((s, i) => {
				if (s.kind !== "hold" || s.style === "hold") {
					return;
				}
				const ms = tl.ball[i + 1]!.t0 - s.t0;
				assert.isAbove(ms, 200, "none of no length");
				assert.strictEqual(s.hand, hand);
				if (s.style === "cross") {
					assert.strictEqual(s.move, "legs");
					assert.approximately((ms * s.rate!) / 1000, 1, 0.01);
					crossed += 1;
					hand = "L";
				}
			});
			assert.strictEqual(crossed, 1);
		}
	});

	// Caught on the move a long way out and away in for the layup: down on
	// the floor and up again as he goes up into it, not carried in.
	test("caught on the run, gathered as he goes up for the layup", () => {
		const cut = track(1, 0, [[1000, 4000, { x: 50, y: 25 }, { x: 86, y: 25 }]]);
		cut.acts.push({ t0: 3200, t1: 4300, anim: "layup" });
		const mate = track(2, 0, [[0, 1, { x: 40, y: 20 }, { x: 40, y: 20 }]]);
		const tl = timeline(
			[cut, mate],
			[
				{ kind: "hold", t0: 1000, pid: 1, style: "hold" },
				{
					kind: "fly",
					t0: 4000,
					t1: 5000,
					from: { pid: 1 },
					to: { x: 88.75, y: 25, z: 10 },
				} as BallSeg,
			],
		);
		noCarry(tl);
		const h = holds(tl, 1).at(-1)!;
		assert.isAbove(h[0], 1000);
		assert.isAtMost(h[0], 3200);
	});

	// Staged a stretch at a time, or picked up only to go straight back down
	// on it: the one time he has it, the one dribble - never a second.
	test("held in pieces, or taken up in the middle of his dribble: the once", () => {
		const still = () => [
			track(1, 0, [[0, 1, { x: 60, y: 25 }, { x: 60, y: 25 }]]),
			track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]),
		];
		const pass: BallSeg[] = [
			{
				kind: "fly",
				t0: 4000,
				t1: 4500,
				from: { pid: 1 },
				to: { pid: 2 },
			} as BallSeg,
			{ kind: "hold", t0: 4500, pid: 2, style: "hold" },
		];
		const pieces = timeline(still(), [
			{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
			{ kind: "hold", t0: 3000, pid: 1, style: "hold" },
			...pass,
		]);
		noCarry(pieces);
		assert.deepStrictEqual(holds(pieces, 1), [[2000, 4000]]);
		const twice = timeline(still(), [
			{ kind: "hold", t0: 1000, pid: 1, style: "dribble", hand: "R", rate: 2 },
			{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
			{ kind: "hold", t0: 2500, pid: 1, style: "dribble", hand: "R", rate: 2 },
			...pass,
		]);
		noCarry(twice);
		assert.isEmpty(holds(twice, 1));
	});

	// The ball dead - walked to the line, handed to the man taking it out -
	// is anybody's to carry.
	test("a dead ball is carried", () => {
		const ref = track(1, 0, [[2000, 5000, { x: 20, y: 25 }, { x: 60, y: 25 }]]);
		const mate = track(2, 0, [[0, 1, { x: 70, y: 20 }, { x: 70, y: 20 }]]);
		const ball: BallSeg[] = [
			{ kind: "hold", t0: 2000, pid: 1, style: "hold" },
			{
				kind: "fly",
				t0: 5000,
				t1: 5500,
				from: { pid: 1 },
				to: { pid: 2 },
			} as BallSeg,
			{ kind: "hold", t0: 5500, pid: 2, style: "hold" },
		];
		const tl = timeline([ref, mate], structuredClone(ball), [["pf", 1500]]);
		noCarry(tl);
		assert.deepStrictEqual(tl.ball, ball);
	});
});
