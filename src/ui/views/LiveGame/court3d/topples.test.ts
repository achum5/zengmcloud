import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline, Move, Track } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { compile } from "./testGame.ts";
import { knocks, losesBalance } from "./topples.ts";

// One man runs across the floor; another, `aside` of his way, comes the other
// way, or stands there. A third has the ball out of the way of it.
type Pt = { x: number; y: number };
const RUNNER = 1;
const OTHER = 2;
const HANDLER = 3;
const MEET = 3000;
const base = compile("a", 4).tl;
const moving = (way: (t: number) => Pt): Move[] =>
	Array.from({ length: 120 }, (_, i) => {
		const t0 = i * 100;
		const [from, to] = [way(t0), way(t0 + 100)];
		const v = Math.hypot(to.x - from.x, to.y - from.y) * 10;
		return {
			t0,
			t1: t0 + 100,
			from,
			to,
			anim: "run",
			v0: v,
			v1: v,
			steady: true,
		};
	});
const man = (pid: number, team: 0 | 1, way: (t: number) => Pt): Track => ({
	pid,
	team,
	start: way(0),
	moves: moving(way),
	acts: [],
	arms: [],
	faces: [[0, 1]],
	looks: [],
	shown: [[0, true]],
});
// (There at `pace` till a while past MEET, then stood.)
const past = (y: number, pace: number) => (t: number) => ({
	x: 50 + (pace * (Math.min(t, MEET + 700) - MEET)) / 1000,
	y,
});
const play = (pace: number, back: number, aside: number): CourtTimeline => {
	const ball: BallSeg[] = [
		{ kind: "hold", t0: 0, pid: HANDLER, style: "dribble", hand: "R" },
	];
	return {
		...base,
		tracks: new Map([
			[RUNNER, man(RUNNER, 0, past(20, pace))],
			[OTHER, man(OTHER, 1, past(20 + aside, -back))],
			[HANDLER, man(HANDLER, 0, () => ({ x: 20, y: 40 }))],
		]),
		ball,
		fx: [],
		fast: [],
		cuts: [],
		clips: undefined,
		end: 12000,
	};
};
const even = () => 0.5;
const falls = (tl: CourtTimeline, pid: number) =>
	tl.tracks.get(pid)!.acts.filter((a) => a.fell);

describe("3D: knocked off his balance", () => {
	test("run into each other flat out, one goes down; by each other, nobody", () => {
		const hard = play(17, 13, 0.6);
		assert.isNotEmpty(losesBalance(hard, even));
		assert.lengthOf([...falls(hard, RUNNER), ...falls(hard, OTHER)], 1);
		for (const tl of [play(17, 13, 3.5), play(4, 3, 0.6)]) {
			assert.isEmpty(losesBalance(tl, even));
		}
	});

	test("it asks more of him in the air, and of a weak man than a strong one", () => {
		const asked = (tl: CourtTimeline, level: () => number) =>
			Math.max(
				...knocks(tl, level, 0, tl.end)
					.filter((k) => k.tr.pid === RUNNER)
					.map((k) => k.over),
			);
		const stood = asked(play(9, 4, 0.8), even);
		const tl = play(9, 4, 0.8);
		tl.tracks.get(RUNNER)!.acts.push({
			t0: MEET - 500,
			t1: MEET + 500,
			anim: "layup",
			jump: [0.3, 0.8, 1.8],
		});
		assert.isAbove(asked(tl, even), stood * 1.3);
		assert.isAbove(
			asked(play(9, 4, 0.8), () => 0.1),
			asked(play(9, 4, 0.8), () => 0.9),
		);
	});

	test("in the air, it is as he lands that he goes", () => {
		const tl = play(12, 6, 0.6);
		const act = {
			t0: MEET - 500,
			t1: MEET + 500,
			anim: "layup" as const,
			jump: [0.3, 0.8, 1.8] as [number, number, number],
		};
		tl.tracks.get(RUNNER)!.acts.push(act);
		losesBalance(tl, even);
		const [fell] = falls(tl, RUNNER);
		assert.isDefined(fell);
		assert.closeTo(fell!.t0, MEET + 300, 60);
	});

	test("never with the ball, or wanted for something", () => {
		const has = play(17, 13, 0.6);
		has.ball = [
			{ kind: "hold", t0: 0, pid: RUNNER, style: "dribble", hand: "R" },
		];
		losesBalance(has, even);
		assert.isEmpty(falls(has, RUNNER));
		const wanted = play(17, 13, 0.6);
		for (const pid of [RUNNER, OTHER]) {
			wanted.tracks
				.get(pid)!
				.acts.push({ t0: MEET + 400, t1: MEET + 900, anim: "catch" });
		}
		assert.isEmpty(losesBalance(wanted, even));
	});

	test("nobody once the whistle has gone, and he is back where he was going", () => {
		const blown = play(17, 13, 0.6);
		blown.fx = [{ kind: "whistle", t: MEET - 2500 }];
		assert.isEmpty(losesBalance(blown, even));
		const was = play(17, 13, 0.6);
		const tl = play(17, 13, 0.6);
		const [went] = losesBalance(tl, even);
		const pid = went!.tr.pid;
		const [a, b] = [tl, was].map((q) =>
			floorSpotOf(q.tracks.get(pid)!, 11000)!,
		);
		assert.isBelow(Math.hypot(a!.x - b!.x, a!.y - b!.y), 0.05);
		assert.deepEqual(tl.ball, was.ball);
	});
});
