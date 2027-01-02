import { assert, test } from "vitest";
import { givesWay, poundsOf, TYPICAL_LB, weighs } from "./heavy.ts";

const tl = {
	gaits: new Map([
		[1, { pounds: 180 }],
		[2, { pounds: 270 }],
		[3, {}],
	]),
};

test("a man weighs what he is listed at, and in an older game what his height and strength say", () => {
	assert.strictEqual(poundsOf({ weight: 243, stre: 20 }, 75), 243);
	assert.closeTo(poundsOf({ stre: 50 }, 79), TYPICAL_LB, 1);
	assert.isAbove(poundsOf({ stre: 50 }, 84), poundsOf({ stre: 50 }, 75) + 35);
	assert.isAbove(poundsOf({ stre: 80 }, 79), poundsOf({ stre: 30 }, 79) + 30);
	assert.strictEqual(weighs(tl, 3), TYPICAL_LB);
	assert.strictEqual(weighs({}, 1), TYPICAL_LB);
});

test("two men give way to each other by what the other weighs", () => {
	assert.closeTo(givesWay(tl, 1, 2), 0.6, 1e-9);
	assert.closeTo(givesWay(tl, 1, 2) + givesWay(tl, 2, 1), 1, 1e-9);
	assert.strictEqual(givesWay({}, 1, 2), 0.5);
	// (Only one of them able to, or the one at it twice as hard.)
	assert.strictEqual(givesWay(tl, 2, 1, 1, 0), 1);
	assert.closeTo(givesWay(tl, 2, 1, 3, 1), 2 / 3, 1e-9);
});
