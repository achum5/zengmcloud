import { assert, describe, test } from "vitest";
import { isLefty, leftyByChance, leftyOf, withHands } from "./lefty.ts";

describe("lefty", () => {
	test("as many as in the NBA, the same men every time", () => {
		let lefties = 0;
		for (let pid = 0; pid < 20000; pid++) {
			if (isLefty(pid)) {
				lefties += 1;
			}
			assert.strictEqual(isLefty(pid), leftyByChance(pid));
		}
		assert.closeTo(lefties / 20000, 248 / 2790, 0.005);
	});

	test("his hand picked: that one, while the game is staged", () => {
		const righty = [...Array(100).keys()].find((pid) => !leftyByChance(pid))!;
		const lefty = [...Array(100).keys()].find((pid) => leftyByChance(pid))!;
		const other = [...Array(100).keys()].find(
			(pid) => pid !== righty && pid !== lefty,
		)!;
		const seen = withHands(
			[{ pid: righty, hand: "L" }, { pid: lefty, hand: "R" }, { pid: other }],
			() => [isLefty(righty), isLefty(lefty), isLefty(other)],
		);
		assert.deepEqual(seen, [true, false, leftyByChance(other)]);
		// Staged: by chance again.
		assert.isFalse(isLefty(righty));
		assert.isTrue(isLefty(lefty));
		// (Even when the staging throws.)
		assert.throws(() =>
			withHands([{ pid: righty, hand: "L" }], () => {
				throw new Error("x");
			}),
		);
		assert.isFalse(isLefty(righty));
	});

	test("outside the staging, by his hand as it is picked", () => {
		assert.isTrue(leftyOf(1, "L"));
		assert.isFalse(leftyOf(1, "R"));
		for (let pid = 0; pid < 50; pid++) {
			assert.strictEqual(leftyOf(pid, undefined), leftyByChance(pid));
		}
	});
});
