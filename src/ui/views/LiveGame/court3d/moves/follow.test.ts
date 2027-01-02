import { assert, describe, test } from "vitest";
import {
	followAt,
	followFor,
	type Shot,
	thrownFor,
	type Thrown,
	wholly,
} from "./follow.ts";

const arms = {
	shN: 150,
	elN: 8,
	abN: 0,
	wrN: -100,
	shF: 130,
	elF: 30,
	abF: 10,
	wrF: 12,
	elbowN: 0,
	elbowF: 0,
	tuck: 1,
	girdle: 0.3,
};
const shot = (s: Partial<Shot> = {}): Shot => ({
	release: 0,
	landed: 330,
	rim: 1000,
	runs: Infinity,
	busy: Infinity,
	ball: Infinity,
	made: false,
	falling: false,
	filmed: false,
	own: 0.5,
	both: 0.9,
	draw: 0.5,
	arms,
	through: 90,
	...s,
});
const thrown = (p: Partial<Thrown> = {}): Thrown => ({
	release: 0,
	far: 15,
	pace: 0,
	busy: Infinity,
	ball: Infinity,
	own: 0.5,
	draw: 0.5,
	arms,
	through: 130,
	...p,
});

describe("his arms after his shot", () => {
	test("up till it is at the rim or about, whatever way he shoots it", () => {
		for (const own of [0, 0.5, 1]) {
			const f = followFor(shot({ own }));
			assert.isAbove(f.shoots[0], 700);
			assert.isBelow(f.shoots[0], 1600);
			assert.closeTo(followAt(f, 600)!.wN, 1, 1e-9);
		}
		assert.isAbove(
			followFor(shot({ rim: 1300 })).shoots[0],
			followFor(shot({ rim: 800 })).shoots[0] + 300,
		);
	});

	test("at the line both hands stay up there till it gets there, and come down no faster than arms do", () => {
		for (const filmed of [true, false]) {
			for (const [own, draw] of [
				[0, 0.1],
				[0.5, 0.5],
				[1, 0.9],
			] as const) {
				const f = followFor(
					shot({ own, draw, filmed, line: true, landed: 250 }),
				);
				for (const t of [200, 400, 550]) {
					const at = followAt(f, t)!;
					assert.closeTo(at.holds, 1, 1e-9);
					assert.closeTo(at.other, 1, 1e-9);
				}
				for (const [from, till] of [f.shoots, f.guides]) {
					assert.isAtLeast(till - from, 330);
				}
				// (One and then the other.)
				assert.isAtLeast(Math.abs(f.shoots[0] - f.guides[0]), 100);
			}
		}
	});

	test("down for a reason: off at a run, on to something else, the ball his", () => {
		for (const why of ["runs", "busy", "ball"] as const) {
			assert.closeTo(followFor(shot({ [why]: 650 })).shoots[0], 650, 1e-9);
		}
	});

	test("some with both hands, the rest with the one", () => {
		assert.isAbove(followFor(shot({ both: 0.1 })).guides[0], 800);
		assert.isBelow(followFor(shot({ both: 0.9 })).guides[0], 560);
	});

	test("his shooting arm is the shot's own till it is down, and no part of it after", () => {
		const f = followFor(shot());
		const [starts, down] = f.shoots;
		for (const t of [1, 40, 90, 330, 700, starts]) {
			assert.closeTo(followAt(f, t)!.holds, 1, 1e-9, String(t));
		}
		let was = 1;
		for (let t = starts; t < down; t += 16) {
			const now = followAt(f, t)!.holds;
			assert.isAtMost(now, was + 1e-9);
			was = now;
		}
		assert.isBelow(was, 0.05);
	});

	test("moving by himself, it goes from where the shot had it: not let down twice", () => {
		const f = followFor(shot());
		const at = followAt(f, (f.shoots[0] + f.shoots[1]) / 2)!;
		assert.isBelow(at.wN, 1);
		assert.deepEqual(wholly(at, 0), at);
		const w = wholly(at, 1);
		assert.closeTo(w.wN, 1, 1e-9);
		assert.closeTo(w.elN, at.elN - at.gives, 1e-9);
	});
});

describe("his hands after a pass", () => {
	test("out longer, and more, the further he throws it - in sooner on the run", () => {
		const near = thrownFor(thrown({ far: 5 }));
		const far = thrownFor(thrown({ far: 30 }));
		assert.isAbove(far.shoots[0], near.shoots[0] + 150);
		assert.isAbove(far.most, near.most + 0.3);
		assert.isBelow(
			thrownFor(thrown({ far: 30, pace: 16 })).shoots[0],
			far.shoots[0] - 80,
		);
	});

	test("none of it kept off the rest of him, as a shot's is", () => {
		const f = thrownFor(thrown());
		for (let t = 0; t < 1200; t += 50) {
			assert.equal(followAt(f, t)?.holds ?? 0, 0);
		}
	});
});
