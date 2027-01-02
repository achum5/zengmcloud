import { assert, test } from "vitest";
import {
	fingersOn,
	GRAVITY,
	handDepth,
	handThrough,
	heightInAir,
	highOf,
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
		// As on film: in his hand most of it, a tenth of a second or two either side
		// of the floor in the air.
		const share = off + 1 - on;
		assert.isAbove(share, 0.5, `${beat} s`);
		assert.isBelow(share, 0.8, `${beat} s`);
		assert.isBelow((on - off) * beat, 0.42, `${beat} s`);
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

test("how high it comes up is his man's and his pace's doing, as NBA men have it", () => {
	const going = {
		gap: 0.6,
		near: 4,
		pace: 6,
		gain: 0,
		came: false,
		goes: false,
	};
	const high = highOf(going);
	assert.isAbove(high, 3);
	assert.isBelow(high, 3.4);
	// Nobody near him, a slower bounce, quicker over the floor: higher.
	assert.isAbove(highOf({ ...going, near: 14 }), high + 0.2);
	assert.isAbove(highOf({ ...going, gap: 0.8 }), high + 0.2);
	assert.isAbove(highOf({ ...going, pace: 14 }), high + 0.1);
	// Taking off, or taking it across: lower.
	assert.isBelow(highOf({ ...going, gain: 6 }), high - 0.1);
	assert.isBelow(highOf({ ...going, goes: true }), high);
	assert.isBelow(highOf({ ...going, came: true }), high);
	// (No jump at any beat.)
	for (let gap = 0.3; gap < 1.3; gap += 0.01) {
		const by =
			highOf({ ...going, gap: gap + 0.01 }) - highOf({ ...going, gap });
		assert.isAtLeast(by, -1e-9);
		assert.isBelow(by, 0.06);
	}
});

test("his hand goes on after the ball and comes to meet it, never stopped with it gone", () => {
	const inHand = inHandOf(0.25, 0.35, 3.2, 3.4);
	const [off, on] = inHand;
	let was = handThrough(0, inHand);
	for (let ph = 0.002; ph < 1; ph += 0.002) {
		const now = handThrough(ph, inHand);
		assert.isBelow(Math.abs(now - was), 0.03, `${ph}`);
		if (ph > off + 0.01 && ph < on - 0.01) {
			assert.isAbove(now, 1);
			assert.isBelow(now, 1.45);
		} else if (ph < off || ph > on) {
			assert.closeTo(now, handDepth(ph, inHand), 1e-9);
		}
		was = now;
	}
});
