import { assert, test } from "vitest";
import { drawVeil } from "./veil.ts";

// The picture's black and white in the picture itself, the same as the page
// lays them over it (see Overlays.tsx): black so much of the way, white so much
// of the way over that.
test("dipped to black and flashed to white as the page would", () => {
	const canvas = document.createElement("canvas");
	canvas.width = 8;
	canvas.height = 8;
	const gl = canvas.getContext("webgl2", { alpha: false, stencil: true })!;
	const px = new Uint8Array(4);
	for (const [dip, flash] of [
		[0, 0],
		[0.3, 0],
		[1, 0],
		[0, 0.6],
		[0, 1],
		[0.5, 0.5],
		[1.4, -0.2],
	] as const) {
		// (Whatever the picture left on.)
		gl.enable(gl.DEPTH_TEST);
		gl.enable(gl.CULL_FACE);
		gl.enable(gl.STENCIL_TEST);
		gl.disable(gl.SCISSOR_TEST);
		gl.clearColor(200 / 255, 100 / 255, 40 / 255, 1);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
		drawVeil(gl, 8, 8, dip, flash);
		const d = Math.min(1, Math.max(0, dip));
		const f = Math.min(1, Math.max(0, flash));
		for (const [x, y] of [
			[0, 0],
			[7, 7],
			[0, 7],
			[4, 3],
		] as const) {
			gl.readPixels(x, y, 1, 1, gl.RGBA, gl.UNSIGNED_BYTE, px);
			for (const [k, c] of [200, 100, 40].entries()) {
				assert.closeTo(px[k]!, c * (1 - d) * (1 - f) + 255 * f, 1.6);
			}
		}
		assert.strictEqual(gl.getError(), gl.NO_ERROR);
	}
});
