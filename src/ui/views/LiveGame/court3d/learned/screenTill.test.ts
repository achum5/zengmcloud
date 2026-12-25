import { assert, test } from "vitest";
import { SCREEN_TILL, screenTill } from "./screenTill.ts";

test("screens come as the shot does", () => {
	const { at, lg } = SCREEN_TILL;
	assert.strictEqual(at.length, lg.length);
	at.forEach((t, k) => assert.closeTo(screenTill(t), lg[k]!, 1e-9));
	// (Flat past both ends.)
	assert.strictEqual(screenTill(-20), lg[0]);
	assert.strictEqual(screenTill(900), lg.at(-1));
	// (Likelier with 2 s to go than with 8.)
	assert.isAbove(screenTill(20), screenTill(80) + 1);
});
