import { assert, describe, test } from "vitest";
import type { Act, BallSeg, CourtTimeline, Track } from "../director.ts";
import { forgetTurns, runSpotOf } from "../evaluate.ts";
import type { Pt } from "../geometry.ts";
import {
	hisRunTo,
	pickUpsOf,
	thereForIt,
	thereToPickUp,
	thereToTip,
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
		assert.isTrue(thereForIt(tl, 1, 4600, run, -Infinity));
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
		assert.isFalse(thereForIt(tl, 1, 4600, run, -Infinity));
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

	test("under one he only gets a hand to, as he gets it", () => {
		const tr = man({ x: 70, y: 25 });
		const off = { x: 66, y: 30, z: 9 };
		const tl = game(tr, [
			{ kind: "fly", t0: 2000, t1: 3000, from: { pid: 2 }, to: off },
			{
				kind: "fly",
				t0: 3000,
				t1: 4600,
				from: off,
				to: { x: 74, y: 25, z: 9 },
				by: 1,
			},
			{
				kind: "fly",
				t0: 4600,
				t1: 5000,
				from: { x: 74, y: 25, z: 9 },
				to: { pid: 3 },
			},
		]);
		const at = { x: 74, y: 25 };
		assert.isAbove(gap(runSpotOf(tr, 4600), at), 5);
		thereToTip(tl);
		assert.isBelow(gap(runSpotOf(tr, 4600), at), 2);
		for (let t = 1000; t < 6500; t += 50) {
			const v = gap(runSpotOf(tr, t), runSpotOf(tr, t + 50)) / 0.05;
			assert.isBelow(v, 26, `${t}`);
		}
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
			assert.isBelow(v, 21, `${t}`);
		}
	});
});
