import { assert, describe, test } from "vitest";
import { COLLEGE_MARKS, PRO_MARKS } from "../../../../../common/courtMarks.ts";
import { behindLine, shortOfLine } from "./behindLine.ts";
import { N3, SIDES } from "./body.ts";

describe("how far a spot is from behind the line", () => {
	test("round the arc, straight back from the rim", () => {
		assert.deepEqual([...shortOfLine(PRO_MARKS, 24, 0, 1)], [0, 0]);
		const [x, y] = shortOfLine(PRO_MARKS, 23, 0, 1);
		assert.closeTo(x, 0.75, 1e-9);
		assert.closeTo(y, 0, 1e-9);
		// (At the other end, the same the other way round.)
		assert.closeTo(shortOfLine(PRO_MARKS, -23, 0, -1)[0], -0.75, 1e-9);
	});

	test("in the corners, straight out to the sideline", () => {
		assert.deepEqual([...shortOfLine(PRO_MARKS, 2, -21.5, 1)], [0, -0.5]);
		assert.deepEqual([...shortOfLine(PRO_MARKS, 2, 22.1, 1)], [0, 0]);
		assert.deepEqual([...shortOfLine(COLLEGE_MARKS, 2, 22, 1)], [0, 0]);
		// (Back behind the basket too.)
		assert.deepEqual([...shortOfLine(PRO_MARKS, -3, 21, 1)], [0, 1]);
	});

	test("so far clear of it, if asked", () => {
		assert.closeTo(shortOfLine(PRO_MARKS, 24, 0, 1, 0.3)[0], 0.05, 1e-9);
	});
});

// A man going up at frame 20 of 30: his right foot down till 5 and again from 12
// on, his left from 9, both off it again from 20.
const PAST = 8;
const N = 30;
const UP = 20;
const man = (right: number, left: number) => {
	const X = new Float64Array(N * N3);
	const down = new Uint8Array(N * 2);
	for (let t = 0; t < N; t++) {
		down[t * 2] = t < 5 || (t >= 12 && t < UP) ? 1 : 0;
		down[t * 2 + 1] = t >= 9 && t < UP ? 1 : 0;
		for (const [s, at] of [right, left].entries()) {
			const [, , ank, toe, heel] = SIDES[s]!;
			for (const [p, by] of [
				[ank, 0],
				[toe, -0.6],
				[heel, 0.13],
			] as const) {
				// (Facing the rim, which is at 0.)
				X[t * N3 + p * 3] = at + by;
			}
		}
	}
	return { X, down };
};
const toeOf = (X: Float64Array, t: number, s: 0 | 1) =>
	X[t * N3 + SIDES[s][3] * 3]!;
const short = (x: number, y: number, clear: number) =>
	shortOfLine(PRO_MARKS, x, y, 1, clear);

test("the foot over the line comes down behind it, the other as it was", () => {
	const { X, down } = man(23.9, 25);
	const was = X.slice();
	behindLine(X, down, N, PAST, N, UP, short);
	for (let t = 12; t < UP; t++) {
		// (Toes, shoe and all - and it stands still there.)
		assert.isAbove(toeOf(X, t, 0) - 0.18, 23.75);
		assert.closeTo(toeOf(X, t, 0), toeOf(X, 12, 0), 1e-9);
		assert.closeTo(toeOf(X, t, 1), toeOf(was, t, 1), 1e-9);
	}
	// (On its way there in the air, a little at a time.)
	for (let t = PAST; t < N; t++) {
		assert.isBelow(
			Math.abs(
				toeOf(X, t, 0) -
					toeOf(was, t, 0) -
					toeOf(X, t - 1, 0) +
					toeOf(was, t - 1, 0),
			),
			0.56,
		);
	}
	assert.closeTo(toeOf(X, N - 1, 0), toeOf(was, N - 1, 0), 1e-9);
});

test("a foot down already is never moved", () => {
	const { X, down } = man(23.9, 25);
	for (let t = 0; t < 12; t++) {
		down[t * 2] = 1;
	}
	const was = X.slice();
	behindLine(X, down, N, PAST, N, UP, short);
	assert.deepEqual([...X], [...was]);
});

test("one he planted inside it on his way back is where he planted it", () => {
	const { X, down } = man(25, 25);
	// (His left: down inside it from 9 to 12, then back behind.)
	for (let t = 9; t < 15; t++) {
		down[t * 2 + 1] = t < 12 ? 1 : 0;
		for (const p of SIDES[1].slice(2)) {
			X[t * N3 + p * 3] = X[t * N3 + p * 3]! - 3;
		}
	}
	const was = X.slice();
	behindLine(X, down, N, PAST, N, UP, short);
	assert.deepEqual([...X], [...was]);
});
