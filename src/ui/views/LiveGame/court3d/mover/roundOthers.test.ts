import { assert, describe, test } from "vitest";
import { N3 } from "./body.ts";
import { legsOf, type Other, roundOthers } from "./roundOthers.ts";

// A man stood up, square, looking along x (left and right of each: shoulders, elbows,
// wrists, hips, knees, ankles, toes, heels; neck, head, hands, nose).
const STOOD = [
	[0, 0.55, 4.9],
	[0, -0.55, 4.9],
	[0.1, 0.75, 3.95],
	[0.1, -0.75, 3.95],
	[0.6, 0.65, 3.3],
	[0.6, -0.65, 3.3],
	[0, 0.28, 3.2],
	[0, -0.28, 3.2],
	[0.35, 0.4, 1.75],
	[0.35, -0.4, 1.75],
	[0, 0.45, 0.33],
	[0, -0.45, 0.33],
	[0.58, 0.45, 0.08],
	[0.58, -0.45, 0.08],
	[-0.13, 0.45, 0.16],
	[-0.13, -0.45, 0.16],
	[0.1, 0, 4.9],
	[0.2, 0, 5.4],
	[0.85, 0.6, 3.2],
	[0.85, -0.6, 3.2],
	[0.65, 0, 5.3],
].flat();
const FRAMES = 20;
const RIGHT = [9, 11, 13, 15] as const;
// His right foot off the floor from the 4th frame, down a step ahead from the 10th: his
// knee half as far on.
const steps = () => {
	const X = new Float32Array(FRAMES * N3);
	const down = new Uint8Array(FRAMES * 2).fill(1);
	for (let f = 0; f < FRAMES; f++) {
		X.set(STOOD, f * N3);
		const u = Math.max(0, Math.min(1, (f - 3) / 7));
		for (const p of RIGHT) {
			const k = f * N3 + p * 3;
			X[k] = X[k]! + (p === 9 ? 0.35 : 0.7) * u;
			X[k + 2] = X[k + 2]! + (p === 9 ? 0.1 : 0.4) * 4 * u * (1 - u);
		}
		if (f >= 4 && f < 10) {
			down[f * 2] = 0;
		}
	}
	return { X, down };
};
// Another man, stood facing him, (x, y) from him.
const facing =
	(x: number, y: number): Other =>
	(_, out) => {
		const X = STOOD.map((v, i) =>
			i % 3 === 0 ? x - v : i % 3 === 1 ? y - v : v,
		);
		legsOf(X, 0, 0, 0, out, 0);
		return true;
	};
const at = (X: Float32Array, f: number, p: number) =>
	[0, 1, 2].map((c) => X[f * N3 + p * 3 + c]!) as [number, number, number];
const between = (a: readonly number[], b: readonly number[]) =>
	Math.hypot(a[0]! - b[0]!, a[1]! - b[1]!, a[2]! - b[2]!);
const long = (X: Float32Array, f: number, p: number, q: number) =>
	between(at(X, f, p), at(X, f, q));
// How near his right shin comes to either of the other's.
const nearest = (X: Float32Array, f: number, other: Other): number => {
	const o = new Float64Array(24);
	other(0, o);
	let least = Infinity;
	const on = (a: readonly number[], b: readonly number[], u: number) =>
		a.map((v, c) => v + (b[c]! - v) * u);
	for (let u = 0; u <= 1; u += 0.05) {
		const p = on(at(X, f, 9), at(X, f, 11), u);
		for (const leg of [0, 12]) {
			for (let v = 0; v <= 1; v += 0.05) {
				const q = on(
					[...o.subarray(leg + 3, leg + 6)],
					[...o.subarray(leg + 6, leg + 9)],
					v,
				);
				least = Math.min(least, between(p, q));
			}
		}
	}
	return least;
};

describe("his feet where another man's legs leave them room", () => {
	test("a step onto another man's foot comes down beside it, his leg as long as it is, and stays", () => {
		const { X: was, down } = steps();
		const X = was.slice();
		const raw = was.slice(-8 * N3);
		const other = facing(1.05, 0);
		assert.isBelow(nearest(was, 14, other), 0.2);
		assert.isTrue(
			roundOthers(X, down, 1, FRAMES, 99, [other], (f) =>
				f >= FRAMES - 8 ? { X: raw, at: (f - FRAMES + 8) * N3 } : undefined,
			),
		);
		for (let f = 10; f < FRAMES; f++) {
			assert.isAbove(nearest(X, f, other), 0.26, `frame ${f}`);
			// (Where it came down, flat there.)
			assert.isBelow(between(at(X, f, 11), at(X, 10, 11)), 0.001);
		}
		for (let f = 1; f < FRAMES; f++) {
			assert.closeTo(long(X, f, 11, 13), long(was, f, 11, 13), 0.001);
			assert.isBelow(long(X, f, 7, 11), 3.05);
			// (Nothing of it in a dart; his other leg and the rest of him as they were.)
			const on = between(at(X, f, 11), at(X, f - 1, 11));
			assert.isBelow(on - between(at(was, f, 11), at(was, f - 1, 11)), 0.3);
			for (const p of [0, 1, 4, 5, 6, 7, 8, 10, 12, 14, 17]) {
				assert.isBelow(between(at(X, f, p), at(was, f, p)), 0.001);
			}
		}
		// (What he goes on from is the same.)
		assert.deepEqual([...raw], [...X.subarray((FRAMES - 8) * N3)]);
	});

	test("his knee goes with his foot, and never bends the other way for it", () => {
		const { X, down } = steps();
		// (A leg near straight.)
		for (let f = 0; f < FRAMES; f++) {
			const k = f * N3 + 9 * 3;
			X[k] = (X[f * N3 + 7 * 3]! + X[f * N3 + 11 * 3]!) / 2 + 0.1;
		}
		const was = X.slice();
		roundOthers(X, down, 1, FRAMES, 99, [facing(1.05, 0)]);
		let moved = 0;
		for (let f = 1; f < FRAMES; f++) {
			const [h, k, a] = [at(X, f, 7), at(X, f, 9), at(X, f, 11)];
			const u = (h[2] - k[2]) / (h[2] - a[2]);
			assert.isAbove(k[0] - (h[0] + (a[0] - h[0]) * u), 0, `frame ${f}`);
			moved = Math.max(moved, between(a, at(was, f, 11)));
		}
		assert.isAbove(moved, 0.1);
	});

	test("nobody in its way, or a last step the game's own: as it was", () => {
		const { X: was, down } = steps();
		const X = was.slice();
		assert.isFalse(roundOthers(X, down, 1, FRAMES, 99, [facing(3.5, 0)]));
		assert.isFalse(roundOthers(X, down, 1, FRAMES, 99, [() => false]));
		assert.deepEqual([...X], [...was]);
		roundOthers(X, down, 1, FRAMES, FRAMES, [facing(1.05, 0)]);
		assert.isBelow(between(at(X, 15, 11), at(was, 15, 11)), 0.001);
	});
});
