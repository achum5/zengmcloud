import { expect, test } from "vitest";
import { doneWith } from "./doneWith.ts";

test("what came with a frame: its memory gone once it is read", () => {
	const words = new ArrayBuffer(64);
	const picture = new Uint8Array(32);
	for (const x of [words, picture, "a name", undefined]) {
		doneWith(x);
	}
	expect(words.byteLength).toBe(0);
	expect(picture.length).toBe(0);
});
