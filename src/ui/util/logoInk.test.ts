import { assert, describe, test } from "vitest";
import { inkPixels } from "./logoInk.ts";

// A 40 x 40 picture: see-through, with a solid square (x, y 5 to 34) whose
// left half is white and right half green, and one black pixel in it.
const W = 40;
const picture = () => {
	const px = new Uint8ClampedArray(W * W * 4);
	for (let y = 5; y < 35; y++) {
		for (let x = 5; x < 35; x++) {
			const o = (y * W + x) * 4;
			const white = x < 20;
			px[o] = white ? 255 : 0;
			px[o + 1] = white ? 255 : 122;
			px[o + 2] = white ? 255 : 51;
			px[o + 3] = 255;
		}
	}
	const o = (25 * W + 12) * 4;
	px[o] = px[o + 1] = px[o + 2] = 0;
	return px;
};
const alphaAt = (px: Uint8ClampedArray, x: number, y: number) =>
	px[(y * W + x) * 4 + 3]!;
const RED = [200, 0, 40] as const;

describe("logoInk", () => {
	test("flat: its shape in the ink", () => {
		const out = inkPixels(picture(), W, W, RED, "flat");
		assert.strictEqual(alphaAt(out, 0, 0), 0);
		assert.strictEqual(alphaAt(out, 12, 12), 255);
		assert.deepEqual(
			Array.from(out.subarray((12 * W + 27) * 4, (12 * W + 27) * 4 + 3)),
			[200, 0, 40],
		);
	});

	test("tone: lighter where it's light, darker where it's dark", () => {
		const out = inkPixels(picture(), W, W, RED, "tone");
		const red = (x: number, y: number) => out[(y * W + x) * 4]!;
		assert.isAbove(red(12, 12), 200);
		assert.isBelow(red(27, 12), 200);
		assert.isBelow(red(12, 25), red(27, 12));
	});

	test("lines: its edge, where its colors meet and its dark parts only", () => {
		const out = inkPixels(picture(), W, W, RED, "lines", 0.05);
		// (Its edge, the line between white and green, the black pixel.)
		assert.isAbove(alphaAt(out, 5, 15), 128);
		assert.isAbove(alphaAt(out, 20, 15), 128);
		assert.isAbove(alphaAt(out, 12, 25), 128);
		// (Inside each color, and outside it: nothing.)
		assert.strictEqual(alphaAt(out, 12, 12), 0);
		assert.strictEqual(alphaAt(out, 27, 27), 0);
		assert.strictEqual(alphaAt(out, 0, 0), 0);
	});

	test("edges: the same without what is dark filled in", () => {
		const out = inkPixels(picture(), W, W, RED, "edges", 0.05);
		assert.isAbove(alphaAt(out, 5, 15), 128);
		assert.isAbove(alphaAt(out, 20, 15), 128);
		assert.strictEqual(alphaAt(out, 12, 12), 0);
		// (All dark: only its outline.)
		const dark = new Uint8ClampedArray(W * W * 4);
		for (let y = 5; y < 35; y++) {
			for (let x = 5; x < 35; x++) {
				dark[(y * W + x) * 4 + 3] = 255;
			}
		}
		assert.isAbove(
			alphaAt(inkPixels(dark, W, W, RED, "lines", 0.05), 20, 20),
			128,
		);
		assert.strictEqual(
			alphaAt(inkPixels(dark, W, W, RED, "edges", 0.05), 20, 20),
			0,
		);
	});
});
