import { assert, describe, test } from "vitest";
import { isShoeArtName, shoeArtAt, shoeArtFromPixels } from "./shoeArt.ts";

// A w x h picture, see-through but for the box [x0, x1) x [y0, y1) painted
// `color` (and anything `paint` adds).
const picture = (
	w: number,
	h: number,
	box: [number, number, number, number],
	color: [number, number, number],
	paint?: (x: number, y: number) => [number, number, number] | undefined,
) => {
	const px = new Uint8Array(w * h * 4);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			const c =
				paint?.(x, y) ??
				(x >= box[0] && x < box[1] && y >= box[2] && y < box[3]
					? color
					: undefined);
			if (c) {
				px.set([...c, 255], (y * w + x) * 4);
			}
		}
	}
	return px;
};

describe("shoeArt", () => {
	test("names", () => {
		assert.isTrue(isShoeArtName("pic:abc"));
		assert.isTrue(isShoeArtName("https://example.com/a.png"));
		assert.isFalse(isShoeArtName("pic:"));
		assert.isFalse(isShoeArtName("white"));
	});

	test("its margin cut off, and nothing shown is nothing", () => {
		const art = shoeArtFromPixels(
			picture(20, 10, [5, 15, 4, 8], [200, 0, 0]),
			20,
			10,
		)!;
		assert.strictEqual(art.w, 10);
		assert.strictEqual(art.h, 4);
		assert.isUndefined(shoeArtFromPixels(new Uint8Array(4 * 4 * 4), 4, 4));
	});

	test("stood up: solid from floor to collar, sole at the bottom", () => {
		// A low shoe, red, its sole black, a lace standing off its top with a
		// gap under it, and a see-through hole in it.
		const w = 60;
		const h = 60;
		const px = picture(w, h, [0, w, 20, h], [200, 0, 0], (x, y) =>
			y >= 52
				? [0, 0, 0]
				: y >= 14 && y < 16 && x >= 30 && x < 34
					? [0, 0, 200]
					: undefined,
		);
		px[(30 * w + 40) * 4 + 3] = 0;
		const art = shoeArtFromPixels(px, w, h)!;
		const out: [number, number, number, number] = [0, 0, 0, 0];
		for (const u of [0, 0.25, 0.5, 0.52, 0.75, 1]) {
			// Up the 3D shoe to its top: there, and red.
			for (const v of [0.98, 0.5, 0.35]) {
				shoeArtAt(art, u, v, out);
				assert.closeTo(out[3], 1, 1e-9, `${u} ${v}`);
				assert.strictEqual(Math.round(out[0]), 200, `${u} ${v}`);
				assert.strictEqual(Math.round(out[2]), 0, `${u} ${v}`);
			}
			shoeArtAt(art, u, 0.02, out);
			assert.strictEqual(Math.round(out[0]), 0, `${u} sole`);
		}
	});
});
