import { assert, test } from "vitest";
import { runTo, slowTo, upCourt } from "./upCourt.ts";

test("a man out toward half court goes no farther out on his own", () => {
	// Standing there, his middle draw has him stay or come back in.
	for (const x of [38, 41, 44, 48]) {
		assert.isAtMost(upCourt(x, 0, 0.5), 0);
	}
	// The farther out, the sooner he turns back.
	assert.isBelow(upCourt(48, 0, 0.5), upCourt(35, 0, 0.5));
});

test("goes on by how he is going, and by his draw", () => {
	assert.isAbove(upCourt(35, 8, 0.5), upCourt(35, 2, 0.5));
	assert.isAbove(upCourt(35, 2, 0.9), upCourt(35, 2, 0.1));
	// No faster than he is already going, near enough.
	assert.isBelow(upCourt(44, 8, 0.5), 8 * 0.4);
});

test("a run out ends, and he slows to it", () => {
	assert.isAbove(runTo(31, 8, 0.5), runTo(31, 2, 0.5));
	assert.isAbove(runTo(31, 8, 0.9), runTo(31, 8, 0.1));
	// Far to go, he hardly slows; near it, he does; past it, as hard as he can.
	assert.isAbove(slowTo(8, 30), 3);
	assert.isBelow(slowTo(8, 3), 2.4);
	assert.isAbove(slowTo(8, -1), 1.9);
	// Nearly there and slow, he stops there and goes no farther.
	assert.closeTo(slowTo(1, 0.2), 0.2, 1e-9);
	// Step by step he comes to a stop by where it ends.
	let x = 0;
	let v = 10;
	for (let k = 0; k < 20 && v > 0.1; k++) {
		const on = slowTo(v, 9 - x);
		v = Math.max(0, (2 * on) / 0.4 - v);
		x += on;
	}
	assert.closeTo(x, 9, 0.5);
});
