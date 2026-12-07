import { assert, test } from "vitest";
import { parseCourt3DSpeed, parseLiveGameView } from "./setting.ts";

// The 3D court was "retro" and then "2.5d" before it was "3d": a browser that
// picked it under either name, or a device on an older version broadcasting
// its view, still gets the 3D court.
test("every name the 3D court has had reads as 3D", () => {
	for (const value of ["3d", "2.5d", "retro"]) {
		assert.strictEqual(parseLiveGameView(value), "3d");
	}
});

test("anything else is the classic court", () => {
	for (const value of [undefined, null, "", "classic", "4d"]) {
		assert.strictEqual(parseLiveGameView(value), "classic");
	}
});

// Saved as the string the speed menu wrote.
test("every 3D speed offered reads back as itself", () => {
	for (const value of ["1", "1.25", "1.5", "1.75", "2"]) {
		assert.strictEqual(parseCourt3DSpeed(value), Number(value));
	}
});

test("the old 4x and 8x are 2x, anything else 1x", () => {
	assert.strictEqual(parseCourt3DSpeed("4"), 2);
	assert.strictEqual(parseCourt3DSpeed("8"), 2);
	for (const value of [undefined, null, "", "1.3", "fast"]) {
		assert.strictEqual(parseCourt3DSpeed(value), 1);
	}
});
