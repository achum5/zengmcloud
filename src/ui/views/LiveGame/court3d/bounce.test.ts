import { assert, test } from "vitest";
import {
	fingersOn,
	GRAVITY,
	handDepth,
	heightInAir,
	inHandOf,
	STROKE,
	topOf,
	DOWN,
} from "./bounce.ts";

const BALL = 0.39;

test("the ball leaves his hand as fast as it falls from there, and is met as fast as it comes up", () => {
	for (const beat of [0.36, 0.45, 0.6, 0.8, 1.1]) {
		const down = beat * DOWN;
		const up = beat - down;
		const [off, on] = inHandOf(down, up);
		const fall = topOf(beat) - BALL;
		for (const [held, air] of [
			[off * beat, down - off * beat],
			[(1 - on) * beat, on * beat - down],
		] as const) {
			// (Quicker evenly from rest over his stroke.)
			const speed = (2 * STROKE * fall) / held;
			const rest = speed * air + 0.5 * GRAVITY * air * air;
			assert.closeTo(rest, (1 - STROKE) * fall, 0.02, `${beat} s`);
		}
		// As on film: in his hand most of it, a tenth of a second either side
		// of the floor in the air.
		const share = off + 1 - on;
		assert.isAbove(share, 0.5, `${beat} s`);
		assert.isBelow(share, 0.8, `${beat} s`);
		assert.isBelow((on - off) * beat, 0.4, `${beat} s`);
	}
});

test("in the air it falls as anything falls", () => {
	const at = (u: number) => heightInAir(3, 1, 0.4, u);
	assert.closeTo(at(0), 3, 1e-12);
	assert.closeTo(at(1), 1, 1e-12);
	const h = 0.01;
	const bend = (at(0.5 + h) - 2 * at(0.5) + at(0.5 - h)) / (h * 0.4) ** 2;
	assert.closeTo(bend, -GRAVITY, 1e-6);
});

test("his hand is with it all the while he has it, low while he has not", () => {
	const inHand = inHandOf(0.21, 0.29);
	const [off, on] = inHand;
	assert.equal(handDepth(0, inHand, 0.2), 0);
	assert.closeTo(handDepth(1, inHand, 0.2), 0, 1e-12);
	for (let ph = off; ph <= on; ph += 0.02) {
		assert.isAtLeast(handDepth(ph, inHand, 0.2), 1);
		assert.isAtMost(handDepth(ph, inHand, 0.2), 1.2 + 1e-9);
	}
	for (let ph = 0; ph <= 1; ph += 0.05) {
		const has = ph <= off || ph >= on;
		assert.equal(fingersOn(ph, inHand) === 1, has, `${ph}`);
	}
});
