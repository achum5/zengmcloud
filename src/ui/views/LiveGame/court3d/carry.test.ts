import { assert, test } from "vitest";
import {
	CARRIERS,
	carried,
	carriedRight,
	carryTest,
	uncarried,
} from "./carry.ts";

test("pixels come out of each carrier as they went in", async () => {
	// (Every byte, and more than one step of text.)
	const px = new Uint8ClampedArray(0x8000 * 2 + 777);
	for (let i = 0; i < px.length; i++) {
		px[i] = (i * 37 + (i >> 8)) & 255;
	}
	for (const how of CARRIERS) {
		const back = await uncarried(structuredClone(carried(px, how)));
		assert.deepEqual(back, px, how);
		assert.isTrue(await carriedRight(structuredClone(carryTest(how))), how);
	}
});
