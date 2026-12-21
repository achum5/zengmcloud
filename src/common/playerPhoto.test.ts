import { assert, test } from "vitest";
import { BLANK_FACE, photoOf } from "./playerPhoto.ts";

test("a photo is one, the blank picture isn't", () => {
	assert.strictEqual(
		photoOf("https://example.com/him.png"),
		"https://example.com/him.png",
	);
	assert.isUndefined(photoOf(BLANK_FACE));
	assert.isUndefined(photoOf(`https://example.com${BLANK_FACE}`));
	assert.isUndefined(photoOf(""));
	assert.isUndefined(photoOf(undefined));
});
