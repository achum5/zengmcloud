import { assert, describe, test } from "vitest";
import { ROLL_LEAST, rollShares } from "./screenWay.ts";

describe("3D game: a screener's way off his screen, as NBA men went", () => {
	test("on his way before he is off it, going hardest half way, there at 2 s", () => {
		const at = rollShares(14, 5, 20, [0, 5, 10, 15, 20])!;
		assert.closeTo(at[0]!, 0, 0.01);
		assert.closeTo(at[4]!, 1, 0.001);
		assert.isAbove(at[1]!, 0.05);
		for (let k = 1; k < at.length; k++) {
			assert.isAbove(at[k]!, at[k - 1]!);
		}
	});

	test("the longer he stays the later he goes", () => {
		const soon = rollShares(14, 4, 20, [10])!;
		const late = rollShares(14, 12, 20, [10])!;
		assert.isAbove(soon[0]!, late[0]! + 0.1);
	});

	test("next to nowhere to go, or no time: nothing asked", () => {
		assert.isUndefined(rollShares(ROLL_LEAST - 0.1, 5, 20, [10]));
		assert.isUndefined(rollShares(14, 15, 4, [2]));
	});
});
