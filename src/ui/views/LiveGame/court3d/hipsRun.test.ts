import { assert, test } from "vitest";
import { hipsOver } from "./evaluate.ts";
import { type FootAt, poseAt } from "./poses.ts";

// Running on steps of his own, his hips turn with his legs (see hipsOver):
// each hip round with its own leg as it swings through - and never further
// than a body turns, however far his feet already have them.
const foot = (yaw: number, swing?: number): FootAt => ({
	f: 0,
	s: 0,
	lift: 0,
	yaw,
	roll: 0,
	w: 1,
	down: swing === undefined,
	swing,
});

test("his hips come round with each leg as it swings through", () => {
	const q = poseAt("run", 0);
	const both = hipsOver(q, [foot(0), foot(0)], 8).legs;
	const right = hipsOver(q, [foot(0, 0.5), foot(0)], 8).legs;
	const left = hipsOver(q, [foot(0), foot(0, 0.5)], 8).legs;
	const plain = hipsOver(q, [foot(0, 0.5), foot(0)], 0).legs;
	const plainL = hipsOver(q, [foot(0), foot(0, 0.5)], 0).legs;
	assert.closeTo(both, 0, 1e-6);
	assert.isAbove(right - plain, 6);
	assert.isBelow(left - plainL, -6);
	// (Coming down, back square.)
	const landing = hipsOver(q, [foot(0, 0.98), foot(0)], 8).legs;
	const square = hipsOver(q, [foot(0, 0.98), foot(0)], 0).legs;
	assert.isBelow(Math.abs(landing - square), 1);
});

test("never turned past how far a body turns", () => {
	const q = poseAt("run", 0);
	const far = (50 * Math.PI) / 180;
	for (const swing of [0.3, 0.5, 0.7]) {
		const legs = hipsOver(q, [foot(far, swing), foot(far)], 9).legs;
		assert.isBelow(Math.abs(legs), 55);
	}
});
