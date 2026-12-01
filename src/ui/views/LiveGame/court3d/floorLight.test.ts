import { assert, test } from "vitest";
import { FLOOR_EDGE } from "./arena.ts";

// The light on the floor baked in Blender (see props.py bake_floor) is
// laid over arena.ts FLOOR_EDGE, edge to edge: its picture as long as the
// floor is for how wide it is.
test("the floor's baked light covers the floor round the court", async () => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const b: Uint8Array = fs.readFileSync("public/img/arena/floor-light.webp");
	const s = (at: number, n: number) =>
		String.fromCharCode(...b.slice(at, at + n));
	assert.strictEqual(s(0, 4), "RIFF");
	assert.strictEqual(s(8, 4), "WEBP");
	assert.strictEqual(s(12, 4), "VP8 ");
	// (A lossy frame's size, after its start code.)
	assert.deepEqual(Array.from(b.slice(23, 26)), [0x9d, 0x01, 0x2a]);
	const w = (b[26]! | (b[27]! << 8)) & 0x3fff;
	const h = (b[28]! | (b[29]! << 8)) & 0x3fff;
	const E = FLOOR_EDGE;
	assert.approximately(w / h, (E.x1 - E.x0) / (E.y1 - E.y0), 0.01);
	assert.isAtLeast(w / (E.x1 - E.x0), 6);
});
