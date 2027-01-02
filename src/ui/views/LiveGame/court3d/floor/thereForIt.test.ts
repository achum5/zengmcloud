import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import { forgetTurns, runSpotOf } from "../evaluate.ts";
import type { Pt } from "../geometry.ts";
import {
	hisRunTo,
	pickUpsOf,
	thereForIt,
	thereToPickUp,
} from "./thereForIt.ts";

// THERE FOR HIS SHOT, AND FOR THE BALL HE PICKS UP (see thereForIt.ts): from
// wherever the floor has left him, he makes it up on his way.

const man = (to: Pt, acts: Act[] = []): Track => ({
	pid: 1,
	team: 0,
	start: { x: 20, y: 25 },
	moves: [{ t0: 1000, t1: 5000, from: { x: 20, y: 25 }, to, anim: "run" }],
	acts,
	arms: [],
	faces: [],
	looks: [],
	shown: [[0, true]],
});
const game = (tr: Track, ball: BallSeg[]) =>
	({
		tracks: new Map([[1, tr]]),
		ball,
		cuts: [],
	}) as unknown as CourtTimeline;
const gap = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);
// (Left 12 ft back of where the director had him, all of it.)
const left = (tr: Track) => {
	tr.start = { x: 8, y: 25 };
	tr.moves = [{ ...tr.moves[0]!, from: tr.start, to: { x: 58, y: 25 } }];
	forgetTurns([tr]);
};

describe("3D: there for it", () => {
	test("at the rim as he throws it down, from 12 ft back", () => {
		const tr = man({ x: 70, y: 25 });
		const tl = game(tr, [{ kind: "hold", t0: 0, pid: 1, style: "dribble" }]);
		const run = hisRunTo(tl, 1, 4600)!;
		const then = { ...runSpotOf(tr, 4600) };
		left(tr);
		assert.isAbove(gap(runSpotOf(tr, 4600), then), 10);
		assert.isDefined(thereForIt(tl, 1, 4600, run, -Infinity));
		assert.isBelow(gap(runSpotOf(tr, 4600), then), 0.2);
		// (On his way, no jump anywhere: no faster than he can run.)
		for (let t = 1000; t < 6500; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 26, `${t}`);
		}
	});

	test("where he would have been anyway, left be", () => {
		const tr = man({ x: 70, y: 25 });
		const tl = game(tr, [{ kind: "hold", t0: 0, pid: 1, style: "dribble" }]);
		const run = hisRunTo(tl, 1, 4600)!;
		assert.isUndefined(thereForIt(tl, 1, 4600, run, -Infinity));
	});

	test("at the ball as he picks it up", () => {
		const tr = man({ x: 70, y: 25 });
		const at = { x: 71.6, y: 25 };
		const tl = game(tr, [
			{ kind: "rest", t0: 0, at: { ...at, z: 0.4 } },
			{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
		]);
		const picks = pickUpsOf(tl);
		assert.lengthOf(picks, 1);
		left(tr);
		assert.isAbove(gap(runSpotOf(tr, 5000), at), 10);
		thereToPickUp(tl, picks, Infinity, -Infinity);
		assert.isBelow(gap(runSpotOf(tr, 5000), at), 2);
		assert.lengthOf(picks, 0);
	});

	test("up for a miss of a shot the floor does not play, where it comes off", () => {
		const played = (again: boolean) => {
			const tr = man({ x: 70, y: 25 });
			const from = { x: 69, y: 25, z: 9 };
			const tl = game(tr, [
				{ kind: "path", t0: 3000, t1: 4960, pts: [0, 69, 25, 9] },
				{ kind: "fly", t0: 4960, t1: 5000, from, to: { pid: 1 } },
				{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
			] as unknown as BallSeg[]);
			const picks = pickUpsOf(tl);
			assert.lengthOf(picks, 1);
			left(tr);
			if (again) {
				tl.ball[1] = { ...tl.ball[1]! };
			}
			thereToPickUp(tl, picks, Infinity, -Infinity);
			return gap(runSpotOf(tr, 5000), from);
		};
		assert.isBelow(played(false), 2);
		// (The floor has played it off the rim again, to where he is: left be.)
		assert.isAbove(played(true), 10);
	});

	test("up for a miss with little time to get there, no faster than he can run", () => {
		const tr = man({ x: 70, y: 25 });
		const from = { x: 69, y: 25, z: 9 };
		const tl = game(tr, [
			{ kind: "path", t0: 3000, t1: 4960, pts: [0, 69, 25, 9] },
			{ kind: "fly", t0: 4960, t1: 5000, from, to: { pid: 1 } },
			{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
		] as unknown as BallSeg[]);
		const picks = pickUpsOf(tl);
		left(tr);
		const was = gap(runSpotOf(tr, 5000), from);
		// (The floor's own till .8 s before he has it.)
		thereToPickUp(tl, picks, Infinity, 4200);
		assert.isBelow(gap(runSpotOf(tr, 5000), from), was - 3);
		for (let t = 1000; t < 7500; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 26, `${t}`);
		}
	});

	test("knocked out of bounds far from him, it lies there till he can be at it", () => {
		const bend: Act = { t0: 4700, t1: 5200, anim: "pickup" };
		const tr = man({ x: 70, y: 25 }, [bend]);
		const at = { x: 71.6, y: 25 };
		const tl = game(tr, [
			{ kind: "rest", t0: 4200, at: { ...at, z: 0.4 } },
			{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
			{ kind: "rest", t0: 8500, at: { ...at, z: 0.4 } },
		]);
		const picks = pickUpsOf(tl);
		tr.start = { x: 34, y: 25 };
		tr.moves = [{ ...tr.moves[0]!, from: tr.start, to: tr.start }];
		forgetTurns([tr]);
		// (The floor's own till 3 s: from then on he is off for it.)
		thereToPickUp(tl, picks, Infinity, 3000);
		const { t0 } = tl.ball[1]!;
		assert(t0 > 5300 && t0 <= 7800, `had at ${t0}`);
		assert.isBelow(gap(runSpotOf(tr, t0), at), 2);
		assert.strictEqual(tr.acts[0]!.t0 - bend.t0, t0 - 5000);
		for (let t = 1000; t < 9500; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 22, `${t}`);
		}
	});

	test("down out of the net far from him, it bounces up for him till he is there", () => {
		const grab: Act = { t0: 4800, t1: 5350, anim: "snatch" };
		const tr = man({ x: 88, y: 25 }, [grab]);
		const from = { x: 89, y: 25, z: 0.39 };
		const tl = game(tr, [
			{
				kind: "path",
				t0: 4300,
				t1: 4860,
				pts: [88.75, 25, 10.1, 88.9, 25, 8, 89, 25, 0.39],
			},
			{ kind: "fly", t0: 4860, t1: 5000, from, to: { pid: 1 } },
			{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
			{ kind: "fly", t0: 5500, t1: 6200, from: { pid: 1 }, to: { pid: 2 } },
		] as unknown as BallSeg[]);
		const picks = pickUpsOf(tl);
		assert.lengthOf(picks, 1);
		tr.start = { x: 72, y: 25 };
		tr.moves = [{ ...tr.moves[0]!, from: tr.start, to: tr.start }];
		forgetTurns([tr]);
		thereToPickUp(tl, picks, Infinity, 4250);
		const { t0 } = tl.ball[2]!;
		assert(t0 > 5150 && t0 <= 5250, `had at ${t0}`);
		const up = tl.ball[1]!;
		assert(up.kind === "fly" && up.t1 === t0);
		assert.isBelow(gap(runSpotOf(tr, t0), from), 2);
		for (let t = 1000; t < 8000; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 32, `${t}`);
		}
	});

	// (The floor has him `back` ft short of where the director has him, till 3.5 s.)
	const loose = (to: Pt, back: number) => {
		const bend: Act = { t0: 4700, t1: 5200, anim: "pickup" };
		const tr = man({ x: to.x - 1.5, y: to.y }, [bend]);
		const tl = game(tr, [
			{ kind: "hold", t0: 0, pid: 2, style: "hold" },
			{
				kind: "fly",
				t0: 3500,
				t1: 4000,
				from: { x: 84, y: 25, z: 9 },
				to: { x: 78, y: 25, z: 0.39 },
			},
			{
				kind: "bounce",
				t0: 4000,
				t1: 5060,
				from: { x: 78, y: 25, z: 0.39 },
				to,
				hops: 1,
				h0: 2,
			},
			{ kind: "hold", t0: 5000, pid: 1, style: "hold" },
			{ kind: "rest", t0: 8500, at: { ...to, z: 0.4 } },
		]);
		const picks = pickUpsOf(tl);
		assert.lengthOf(picks, 1);
		tr.start = { x: to.x - back, y: to.y };
		tr.moves = [{ ...tr.moves[0]!, from: tr.start, to: tr.start }];
		forgetTurns([tr]);
		thereToPickUp(tl, picks, Infinity, 3500);
		for (let t = 1000; t < 9500; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 26, `${t}`);
		}
		return { tr, tl };
	};
	test("knocked loose toward him, it comes to where he can be, on the tick", () => {
		const { tr, tl } = loose({ x: 72, y: 25 }, 40);
		const b = tl.ball[2]!;
		assert(b.kind === "bounce");
		// (Short of where it was to come, and he is at it as he has it.)
		assert.isBelow(b.to.x, 66);
		assert.isBelow(gap(runSpotOf(tr, 5000), b.to), 2.5);
		// (Down on the floor that much nearer him, off the same hand.)
		const f = tl.ball[1]!;
		assert(f.kind === "fly" && !("pid" in f.to));
		assert.isBelow(f.to.x, 78);
		assert.isBelow(gap(f.to, b.from), 0.01);
		assert.strictEqual(tl.ball[3]!.t0, 5000);
	});
	test("out past the line, it lies there till he is at it", () => {
		const { tr, tl } = loose({ x: 72, y: -2 }, 40);
		const [, , b, rest, hold] = tl.ball;
		assert(b!.kind === "bounce" && rest!.kind === "rest");
		assert.deepEqual(b!.to, { x: 72, y: -2 });
		assert.isAbove(hold!.t0, 5300);
		assert.isBelow(gap(runSpotOf(tr, hold!.t0), b!.to), 2.5);
	});
});
