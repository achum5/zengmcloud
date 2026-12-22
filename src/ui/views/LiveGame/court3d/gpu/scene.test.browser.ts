import { assert, test } from "vitest";
import { dropGpu, gpuScene } from "./scene.ts";

// A GAME LEAVES THE CARD WHENEVER IT IS LEFT, however few of its frames were
// drawn: the others play on, and the last takes the card with it.

const canvas = () => {
	const c = document.createElement("canvas");
	c.width = 320;
	c.height = 180;
	return c;
};

test("a game left after any number of frames lets go of what it had", () => {
	for (let frames = 0; frames <= 4; frames++) {
		const one = gpuScene(canvas())!;
		const two = gpuScene(canvas())!;
		assert.ok(one);
		assert.strictEqual(two.on, one.on);
		const { gl } = one;
		const bufs: WebGLBuffer[] = [];
		for (let i = 0; i < frames; i++) {
			bufs.push(one.headBufs.next(gl, gl.UNIFORM_BUFFER, 256));
		}
		dropGpu(one);
		assert.strictEqual(two.on.games.size, 1);
		assert.ok(!gl.isContextLost());
		for (const b of bufs) {
			assert.ok(!gl.isBuffer(b));
		}
		assert.strictEqual(gl.getError(), gl.NO_ERROR);
		dropGpu(two);
		assert.strictEqual(two.on.games.size, 0);
	}
});
