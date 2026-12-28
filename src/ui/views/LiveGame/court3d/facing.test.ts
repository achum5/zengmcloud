import { assert, describe, test } from "vitest";
import { type FaceSees, facesLike } from "./facing.ts";

const D = 180 / Math.PI;
const wrap = (a: number) => a - 360 * Math.round(a / 360);
const off = (a: number, b: number) => Math.abs(wrap((a - b) * D));

// A defender on his way back, the rim straight ahead of him and the ball coming
// behind: how fast, how far from the rim.
const back = (pace: number, rim = 30): FaceSees => ({
	rim,
	ball: [-20, 6],
	man: [-6, -8],
	going: [pace, 0],
	goes: [pace, 0],
	offense: false,
	whose: 0,
	since: 0,
});

describe("which way he faces", () => {
	test("the other way round in a mirror", () => {
		const a = back(8);
		const b: FaceSees = {
			...a,
			ball: [a.ball[0], -a.ball[1]],
			man: [a.man![0], -a.man![1]],
		};
		const f = facesLike(a);
		const g = facesLike(b);
		assert.closeTo(f.watch, g.watch, 1e-9);
		assert.closeTo(f.toK, g.toK, 1e-9);
		assert.closeTo(wrap((f.to + g.to) * D), 0, 1e-6);
		assert.closeTo(wrap((f.way + g.way) * D), 0, 1e-6);
	});

	// (Theirs on film: at 7 ft/s about 8 in 10 still turned to the ball, at 10 ft/s
	// 6 in 10, at a sprint 1 in 4.)
	test("the quicker he runs back, the likelier he has turned to go", () => {
		const watch = [7, 10, 16].map((pace) => facesLike(back(pace)).watch);
		assert.isAbove(watch[0]!, 0.65);
		assert.closeTo(watch[1]!, 0.6, 0.2);
		assert.isBelow(watch[2]!, 0.4);
	});

	test("watching is about the ball, going about his way", () => {
		for (const pace of [5, 8, 11]) {
			const s = back(pace);
			const f = facesLike(s);
			assert.isBelow(off(f.to, Math.atan2(s.ball[1], s.ball[0])), 50);
			assert.isBelow(off(f.way, 0), 35);
		}
	});

	// (At a run without the ball NBA men of its side watch it a third of the time or
	// less, defenders half of it and more.)
	test("a man of the ball's side turns to go sooner than a defender", () => {
		const mate = facesLike({ ...back(9), offense: true });
		assert.isBelow(mate.watch, facesLike(back(9)).watch - 0.15);
	});

	test("stood, he watches it", () => {
		for (const offense of [true, false]) {
			const f = facesLike({ ...back(0, 22), ball: [6, 14], offense });
			assert.isAbove(f.watch, 0.65);
		}
	});
});
