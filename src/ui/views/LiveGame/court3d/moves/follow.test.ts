import { assert, describe, test } from "vitest";
import {
	followAt,
	followFor,
	type Shot,
	thrownFor,
	type Thrown,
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

	test("down for a reason: off at a run, on to something else, the ball his", () => {
		for (const why of ["runs", "busy", "ball"] as const) {
			assert.closeTo(followFor(shot({ [why]: 650 })).shoots[0], 650, 1e-9);
		}
	});

	test("some with both hands, the rest with the one", () => {
		assert.isAbove(followFor(shot({ both: 0.1 })).guides[0], 800);
		assert.isBelow(followFor(shot({ both: 0.9 })).guides[0], 560);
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
});
