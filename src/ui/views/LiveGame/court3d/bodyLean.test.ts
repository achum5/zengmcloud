import { assert, test } from "vitest";
import { leanFromSamples } from "./bodyLean.ts";

const xs = Float64Array.of(-4, -3, -2, 0, 2, 3, 4);
const ys = Float64Array.of(-0.8, 0, 0.2, 0, 0.2, 0, -0.8);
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
