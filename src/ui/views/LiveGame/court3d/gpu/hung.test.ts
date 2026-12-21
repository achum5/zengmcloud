import { assert, test } from "vitest";
import { parseHung } from "./hung.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);

// The jersey held up at a press conference, as tools/court3d-arena/jersey.py
// writes it.
test("the hung jersey's file: its faces all of points it has, in 16 bits", async () => {
	const fs = await importNode("node:fs");
	const raw: Uint8Array = fs.readFileSync("public/img/arena/jersey.bin");
	const hung = parseHung(
		raw.buffer.slice(
			raw.byteOffset,
			raw.byteOffset + raw.byteLength,
		) as ArrayBuffer,
	);
	assert.closeTo(hung.apart, 1.0863, 0.01);
	assert.isAtMost(hung.fine / 3, 6000);
	assert.isBelow(hung.coarse, hung.fine / 3);
});
