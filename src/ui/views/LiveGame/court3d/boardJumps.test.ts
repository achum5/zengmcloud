import { assert, describe, test } from "vitest";
import { type UpAt, upAtTheBoard } from "./boardJumps.ts";
import type { Act, BallSeg, CourtTimeline, Track } from "./director.ts";
import { evalBall, runSpotOf } from "./evaluate.ts";
import type { Pt, Pt3 } from "./geometry.ts";
import { bodyOf } from "./poses.ts";
import { compile } from "./testGame.ts";

// UP FOR A BALL HE CAN GET TO (see boardJumps.ts).

const base = compile("a", 4).tl;
const OFF = 5000;
const GOT = 5700;
const RIM = { x: 88.75, y: 25 };
const up = (t: number): Act => ({
	t0: t - 300,
	t1: t + 300,
	anim: "rebound",
	look: RIM,
	jump: [0.2, 0.8, 1.2],
});
// A miss off the rim at OFF, into `r`'s hands at GOT - off somebody's hand on the way,
// at `tip` - and the men round it, each of them meant to go up for it.
const miss = (r: Pt, others: Pt[], key: number, tip?: Pt3) => {
	const man = (pid: number, team: 0 | 1, start: Pt): Track => ({
		pid,
		team,
		start,
		moves: [],
		acts: [],
		arms: [],
		faces: [],
		looks: [],
		shown: [[0, true]],
	});
	const t = (x: number) => x + key * 50_000;
	const by = man(1, 0, r);
	by.acts = [
		{
			t0: t(GOT - 380),
			t1: t(GOT + 520),
			anim: "board",
			look: RIM,
			jump: [0.2, 0.64, 0.8],
			reach: true,
		},
	];
	const men = others.map((P, i) => {
		const tr = man(i + 2, i % 2 ? 0 : 1, P);
		tr.acts = [up(t(GOT))];
		return tr;
	});
	const TIP = t(OFF + 400);
	const rim = { x: 88, y: 25, z: 10.3 };
	const ball: BallSeg[] = [
		{
			kind: "path",
			t0: t(OFF - 200),
			t1: t(OFF),
			pts: [88.5, 25, 10.2, 88, 25, 10.3],
			v0: { x: 0, y: 0, z: 0 },
			roll0: 0,
			spin: 0,
		},
		...(tip
			? ([
					{ kind: "fly", t0: t(OFF), t1: TIP, from: rim, to: tip },
					{ kind: "fly", t0: TIP, t1: t(GOT), from: tip, to: { pid: 1 } },
				] satisfies BallSeg[])
			: ([
					{ kind: "fly", t0: t(OFF), t1: t(GOT), from: rim, to: { pid: 1 } },
				] satisfies BallSeg[])),
		{ kind: "hold", t0: t(GOT), pid: 1, style: "hold" },
	];
	const tl = {
		...base,
		tracks: new Map([by, ...men].map((tr) => [tr.pid, tr])),
		ball,
		fx: [],
		beats: [],
		shots: [],
		tension: [],
		fast: [],
		cuts: [],
		end: t(20_000),
	} as unknown as CourtTimeline;
	return { tl, went: upAtTheBoard(tl, () => 0.9), by, men };
};
const near = (tl: CourtTimeline, u: UpAt) => {
	const P = runSpotOf(tl.tracks.get(u.pid)!, u.t);
	return Math.hypot(P.x - u.at.x, P.y - u.at.y);
};
const jumps = (tr: Track) => tr.acts.filter((a) => a.anim === "rebound");

describe("up for a ball off the rim", () => {
	test("nobody who can't get to it, whoever was meant to go", () => {
		for (let key = 0; key < 40; key++) {
			const { went, men } = miss(
				{ x: 84, y: 25 },
				[
					{ x: 74, y: 20 },
					{ x: 72, y: 33 },
				],
				key,
			);
			assert.strictEqual(went.length, 0);
			assert(men.every((tr) => jumps(tr).length === 0));
		}
	});

	test("one right there sometimes, his hand at it, the same for the man who gets it", () => {
		let n = 0;
		for (let key = 0; key < 60; key++) {
			const { tl, went, by, men } = miss(
				{ x: 84, y: 25 },
				[
					{ x: 83, y: 28.2 },
					{ x: 70, y: 40 },
				],
				key,
			);
			assert.strictEqual(by.acts.length, 1);
			assert.strictEqual(jumps(men[1]!).length, 0);
			assert.strictEqual(jumps(men[0]!).length, went.length);
			for (const u of went) {
				n++;
				assert.strictEqual(u.pid, 2);
				assert(!u.tips);
				assert.isBelow(near(tl, u), 2.1);
				// (Never up through the man who takes it.)
				const P = runSpotOf(men[0]!, u.t);
				const R = runSpotOf(by, u.t);
				assert.isAbove(Math.hypot(P.x - R.x, P.y - R.y), 1.2);
			}
		}
		assert(n > 8 && n < 50, `${n} of 60`);
	});

	test("off the hand of a man who is there, and the ball turns at it", () => {
		const tip = { x: 85, y: 24, z: 9.6 };
		for (let key = 0; key < 10; key++) {
			const { tl, went } = miss(
				{ x: 82, y: 28 },
				[
					{ x: 82, y: 21.5 },
					{ x: 70, y: 40 },
				],
				key,
				tip,
			);
			const u = went.find((x) => x.tips)!;
			assert.strictEqual(u.pid, 2);
			assert.isBelow(near(tl, u), 1.7);
			const b = evalBall(tl, u.t, () => bodyOf())!;
			assert.isBelow(Math.hypot(b.x - tip.x, b.y - tip.y, b.z - tip.z), 0.1);
		}
	});
});
