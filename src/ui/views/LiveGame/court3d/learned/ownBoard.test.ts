import { assert, describe, test } from "vitest";
import { OWN_FROM, ownBoardOf, ownBoardRow } from "./ownBoard.ts";

describe("who gets his own side's miss", () => {
	test("is the likelier near the rim the nearer the shot, and never the likelier far out", () => {
		for (const before of [0, 1, 2, 3, OWN_FROM]) {
			const row = ownBoardRow(before);
			let last = Infinity;
			for (const r of [0, 3, 6, 9, 12, 16, 20, 24, 28, 40]) {
				const is = ownBoardOf(row, r);
				assert(is <= last + 1e-9, `${before} s before, ${r} ft: ${is}`);
				last = is;
			}
			assert.closeTo(ownBoardOf(row, 16), 0, 1e-9);
		}
		assert(ownBoardOf(ownBoardRow(0), 5) > ownBoardOf(ownBoardRow(3), 5));
	});

	test("is no jump from one moment or place to the next", () => {
		for (let before = 0; before < OWN_FROM; before += 0.1) {
			const a = ownBoardRow(before);
			const b = ownBoardRow(before + 0.1);
			for (let r = 0; r < 35; r += 0.5) {
				assert(Math.abs(ownBoardOf(a, r) - ownBoardOf(b, r)) < 0.1);
				assert(Math.abs(ownBoardOf(a, r) - ownBoardOf(a, r + 0.5)) < 0.1);
			}
		}
	});
});
