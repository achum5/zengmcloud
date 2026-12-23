import { assert, test } from "vitest";
import {
	breaks,
	COUNT,
	goneIn,
	HANDLER_ROOM,
	mayBeIn,
	MOST_IN,
	offLimits,
	outOfLane,
	OVER_HALF,
	overIn,
	toLeaveLane,
} from "./rules.ts";

const withBall = (x: number, y: number, dx = 0, dy = 0, back = Infinity) =>
	offLimits(x, y, dx, dy, HANDLER_ROOM, HANDLER_ROOM, back);

test("with the ball he keeps his feet off every line, and pulls up short of it", () => {
	assert.strictEqual(withBall(20, 25), 0);
	assert.isAbove(withBall(1, 25), 0);
	assert.isAbove(withBall(20, 1), 0);
	assert.isAbove(withBall(20, 49.5), 0);
	// (3 ft off the sideline and going at it at 14 ft/s: over it before he stops.)
	assert.strictEqual(withBall(20, 3, 0, 0), 0);
	assert.isAbove(withBall(20, 3, 0, -1.4), 0);
	assert.strictEqual(withBall(20, 3, 0, 1.4), 0);
});

test("over half court, he may not take it back", () => {
	assert.strictEqual(withBall(OVER_HALF - 0.1, 25, 0, 0, OVER_HALF), 0);
	assert.isAbove(withBall(OVER_HALF + 0.5, 25, 0, 0, OVER_HALF), 0);
	assert.isAbove(withBall(OVER_HALF - 1, 25, 1, 0, OVER_HALF), 0);
	// His hips there, his back foot and the ball are over the line.
	assert.isAtLeast(47 - OVER_HALF, 2);
	assert.strictEqual(overIn(OVER_HALF - 1, 0), 0);
	assert.isAbove(overIn(60, -10), overIn(50, -10));
});

test("breaking a rule counts for more than anything else he is told", () => {
	assert.strictEqual(breaks(0), 0);
	assert.strictEqual(breaks(-3), 0);
	assert.isAbove(breaks(0.01), 1e5);
	assert.isAbove(breaks(2), breaks(1));
});

test("in the lane he is always near enough out of it to be gone in time", () => {
	assert.strictEqual(toLeaveLane(25, 25), 0);
	assert.strictEqual(toLeaveLane(5, 40), 0);
	assert.isAbove(toLeaveLane(5, 25), 8);
	for (let left = COUNT; left >= 0; left--) {
		const most = Math.min(mayBeIn(left), MOST_IN);
		assert.isAtMost(goneIn(most), Math.max(left, goneIn(0)) + 1e-9);
	}
	assert.strictEqual(mayBeIn(0), 0);
	for (const [x, y] of [
		[5, 25],
		[12, 18],
		[17, 31],
	] as const) {
		const [a, b] = outOfLane(x, y, 25, 40);
		assert.strictEqual(toLeaveLane(a, b), 0);
	}
});
