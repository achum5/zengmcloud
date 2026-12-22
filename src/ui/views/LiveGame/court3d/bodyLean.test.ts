import { assert, test } from "vitest";
import {
	chestOn,
	chestOut,
	chestUp,
	loadFromSamples,
	pushOf,
	tipOf,
} from "./bodyLean.ts";

const xs = Float64Array.of(-4, -3, -2, 0, 2, 3, 4);
const ys = Float64Array.of(-0.8, 0, 0.2, 0, 0.2, 0, -0.8);
const leanFromSamples = (
	x: Float64Array,
	y: Float64Array,
	near: number,
	gravity: number,
) => {
	const load = loadFromSamples(x, y, near, gravity);
	return load && tipOf(load);
};
const lean = (near: number) => leanFromSamples(xs, ys, near, 32.2)?.[1] ?? 0;

test("adding another motion window keeps lean continuous through a cut", () => {
	for (const boundary of [200, 300, 400, 500]) {
		assert.closeTo(lean(boundary - 0.01), lean(boundary + 0.01), 0.003);
	}
	assert.isAbove(lean(300), 1);
	assert.equal(lean(500), 0);
});

test("positions beyond a substitution cannot pull the body toward the bench", () => {
	const bench = Float64Array.of(80, 80, 0.2, 0, 0.2, 80, 80);
	assert.equal(leanFromSamples(xs, bench, 300, 32.2)?.[1], lean(300));
	assert.equal(leanFromSamples(xs, bench, 200, 32.2), undefined);
});

test("a steady push has the same lean at every window size once fully visible", () => {
	const curve = Float64Array.of(0.8, 0.45, 0.2, 0, 0.2, 0.45, 0.8);
	for (const near of [400, 425, 475, Infinity]) {
		const result = leanFromSamples(xs, curve, near, 32.2)!;
		assert.closeTo(result[0], 0, 1e-10);
		assert.closeTo(
			result[1],
			(0.42 * Math.atan(10 / 32.2) * 180) / Math.PI,
			1e-10,
		);
	}
});

test("his chest goes on over his feet to get going, and comes up over them to stop", () => {
	// On the run: well past what all of him tips, either way.
	assert.isAbove(chestOn(0.8, 12, 7), 20);
	assert.isBelow(chestOn(-0.8, 12, -7), -11);
	// At a step, and going backward: only as all of him does.
	assert.equal(chestOn(0.8, 2, 3), 3);
	assert.equal(chestOn(0.8, -12, 3), 3);
	// No jump anywhere between: a tenth of a foot a second, a hundredth of
	// all he has.
	for (let v = 0; v <= 24; v += 0.1) {
		for (let g = -1; g <= 1; g += 0.01) {
			const here = chestOn(g, v, 8 * g);
			assert.closeTo(chestOn(g + 0.01, v, 8 * (g + 0.01)), here, 0.5);
			assert.closeTo(chestOn(g, v + 0.1, 8 * g), here, 1.2);
		}
	}
});

test("running on, he comes up out of the lean he got going with", () => {
	assert.equal(chestUp(6), 0);
	assert.equal(chestUp(14), chestUp(22));
	assert.isAbove(chestUp(14), 5);
	for (let v = 0; v <= 24; v += 0.1) {
		assert.closeTo(chestUp(v + 0.1), chestUp(v), 0.4);
	}
});

test("how hard he pushes is the way he pushes, all he has at the most", () => {
	assert.deepEqual(pushOf([0, 0, 10, 0, 1]), [0, 0]);
	const [x, y] = pushOf([3, -4, 10, 0, 1]);
	assert.closeTo(x, 0.6, 1e-6);
	assert.closeTo(y, -0.8, 1e-6);
});

test("he bends no further over than a man does", () => {
	// All of it where there is room, and coming up always all of it.
	assert.equal(chestOut(10, 20), 20);
	assert.equal(chestOut(50, -20), -20);
	// Low on his dribble already, only part of it.
	assert.isBelow(30 + chestOut(30, 45), 54);
	assert.isAbove(30 + chestOut(30, 45), 45);
	// Already bent right over at something: near enough nothing.
	assert.isBelow(chestOut(80, 30), 5);
	for (let on = -30; on <= 60; on += 0.5) {
		assert.closeTo(chestOut(30, on + 0.5), chestOut(30, on), 0.51);
	}
});
