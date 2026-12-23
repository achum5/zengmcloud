import { assert, test } from "vitest";
import {
	driveBend,
	driveSwing,
	drives,
	leanGoing,
	leansOf,
	leanStopping,
	lowGoing,
	lowSetting,
	WEIGHT_FROM,
	WEIGHT_TILL,
	WEIGHTS,
	weighStep,
	weightAt,
} from "./weight.ts";

// One step's own: how high his hips ride and how far on they are, every
// 10 ms round it.
const stepOf = (pace: number, along: number, across = 0) => {
	const own = new Float32Array(WEIGHTS * 2);
	weighStep(own, 0, pace, along, across);
	const up: { ms: number; at: number }[] = [];
	const on: number[] = [];
	for (let ms = WEIGHT_FROM - 20; ms <= WEIGHT_TILL + 20; ms += 10) {
		up.push({ ms, at: weightAt(own, 0, ms) });
		on.push(weightAt(own, WEIGHTS, ms));
	}
	return { up, on };
};
test("pulling up, he comes down onto each foot, lowest just after it lands", () => {
	// (A step every EVERY ms, him over the middle one.)
	const EVERY = 340;
	const ride = (pace: number, along: number) => {
		const own = new Float32Array(WEIGHTS * 2);
		weighStep(own, 0, pace, along, 0);
		let low = { ms: 0, at: Infinity };
		let high = -Infinity;
		for (let ms = 0; ms < EVERY; ms += 10) {
			let at = 0;
			for (let k = -3; k <= 3; k++) {
				at += weightAt(own, 0, ms + k * EVERY);
			}
			if (at < low.at) {
				low = { ms, at };
			}
			high = Math.max(high, at);
		}
		return { low, by: high - low.at };
	};
	for (const pace of [5, 8, 12]) {
		const hard = ride(pace, -12);
		assert.isAtMost(hard.low.ms, 150);
		assert.isAbove(hard.by, 0.08);
		assert.isBelow(hard.low.at, ride(pace, 0).low.at - 0.1);
	}
});

test("he checks as a foot bites pulling up, and comes back to his path", () => {
	const { on } = stepOf(10, -12);
	// (On ahead of it a touch as it lands, back as he is over it.)
	assert.isAbove(Math.max(...on), 0.03);
	assert.isBelow(Math.min(...on), -0.02);
	for (const [pace, along] of [
		[6, 0],
		[14, 0],
		[8, -12],
		[8, 12],
	] as const) {
		const sum = stepOf(pace, along).on.reduce((a, b) => a + b, 0);
		assert.isBelow(Math.abs(sum) / 10, 0.05);
	}
});

test("nothing of it stood still, and none of it jumps", () => {
	for (const { at } of stepOf(0.8, -20, 20).up) {
		assert.strictEqual(Math.abs(at), 0);
	}
	for (const [pace, along, across] of [
		[4, 14, 0],
		[8, -14, 5],
		[17, 0, 14],
	] as const) {
		const { up, on } = stepOf(pace, along, across);
		for (let i = 1; i < up.length; i++) {
			assert.isBelow(Math.abs(up[i]!.at - up[i - 1]!.at), 0.06);
			assert.isBelow(Math.abs(on[i]! - on[i - 1]!), 0.06);
		}
		assert.closeTo(up[0]!.at, 0, 1e-6);
		assert.closeTo(up.at(-1)!.at, 0, 1e-6);
	}
});

test("pushed harder than men on film were, he goes as they did at the most", () => {
	assert.deepEqual(stepOf(10, -14), stepOf(10, -40));
	assert.strictEqual(lowGoing(10, 14, 0), lowGoing(10, 60, 0));
	assert.strictEqual(leanGoing(10, 14, 10), leanGoing(10, 60, 10));
});

test("setting off he is lower, his chest down over his feet - not pulling up", () => {
	assert.isBelow(lowGoing(6, 10, 0), lowGoing(6, 0, 0) - 0.08);
	assert.isAbove(leanGoing(6, 10, 15), 5);
	assert.strictEqual(leanGoing(6, -10, 15), 0);
	assert.strictEqual(leanGoing(0, 10, 15), 0);
	// (Bent far over already, no further.)
	assert.strictEqual(leanGoing(6, 10, 45), 0);
});

test("off from slow he is lower and further over again, and his arms drive", () => {
	assert.isBelow(lowSetting(6, 10, 1), -0.05);
	assert.closeTo(lowSetting(6, 10, 0), 0, 1e-9);
	assert.isAbove(leanGoing(6, 10, 15, 1), leanGoing(6, 10, 15) + 1);
	// (By the push: none of it going along.)
	assert.strictEqual(drives(12, 0), 0);
	const drive = drives(6, 10);
	assert.isAbove(driveSwing(20, -20, drive), 5);
	assert.strictEqual(driveSwing(20, -20, drive), -driveSwing(-20, 20, drive));
	assert.isAbove(driveBend(drive, 1), driveBend(drive, 0));
});

test("a push leans him over as far as he is round to it", () => {
	assert.strictEqual(leansOf(-5, 12), 0);
	assert.strictEqual(leansOf(0, 0), 0);
	assert.isBelow(leansOf(4, 12), 3);
	assert.strictEqual(leansOf(11, 12), 11);
});

test("pulling up hard his chest stays down over his knees - not easing up", () => {
	assert.isAbove(leanStopping(8, 14, 5), 6);
	assert.isAbove(leanStopping(8, 14, 5), leanStopping(8, 9, 5));
	assert.strictEqual(leanStopping(8, 6, 5), 0);
	assert.strictEqual(leanStopping(0, 14, 5), 0);
	assert.strictEqual(leanStopping(8, 14, 45), 0);
});
