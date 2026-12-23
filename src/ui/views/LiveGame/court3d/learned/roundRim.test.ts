import { assert, describe, test } from "vitest";
import { ROUND_TAB, ROUND_WAY, lineRoom, roundBy } from "./roundRim.ts";

describe("3D game: round the rim as the ball comes, as NBA mates went", () => {
	test("a drive at him: he lets it by and goes back up behind it, not on down ahead of it", () => {
		// (On the wing, going down to the corner at 3 ft/s, the ball driven in
		// at him from 20 degrees off: he slows more than one it is going away
		// from up top.)
		const going = 3 * 0.4;
		const at = roundBy(9, 6, 60, 20, 3, 0.5);
		assert.isBelow(at, 0.75 * going);
		// (Stood in the corner: up.)
		assert.isBelow(roundBy(9, 6, 80, 20, 0, 0.5), 0);
		// (Stood the ball's side of it, going away from him: after it, on his
		// way up the side.)
		assert.isBelow(roundBy(9, -6, 80, 40, 0, 0.5), 0);
	});

	test("his draw and his pace: further round the higher, everywhere", () => {
		for (const vin of [0, 3, 9]) {
			for (const way of [-6, 0, 6]) {
				for (const place of [-90, -20, 0, 50, 90]) {
					for (const gap of [0, 25, 70, 160]) {
						for (const v of [-20, -7, 0, 7, 20]) {
							let last = -Infinity;
							for (const u of [0, 0.03, 0.2, 0.5, 0.8, 0.97, 1]) {
								const by = roundBy(vin, way, place, gap, v, u);
								assert.isFinite(by);
								assert.isAtLeast(by, last);
								last = by;
							}
						}
						assert.isBelow(
							roundBy(vin, way, place, gap, -8, 0.5),
							roundBy(vin, way, place, gap, 8, 0.5),
						);
					}
				}
			}
		}
	});

	test("every row its size, whichever way the ball goes", () => {
		assert.deepEqual(
			[
				ROUND_TAB.length,
				ROUND_TAB[0]!.length,
				ROUND_TAB[0]![0]!.length,
				ROUND_TAB[0]![0]![0]!.length,
				ROUND_TAB[0]![0]![0]![0]!.length,
				ROUND_TAB[0]![0]![0]![0]![0]!.length,
			],
			[3, 3, 5, 5, 5, 9],
		);
		assert.notStrictEqual(
			roundBy(9, ROUND_WAY + 1, 60, 20, 0, 0.5),
			roundBy(9, -ROUND_WAY - 1, 60, 20, 0, 0.5),
		);
	});

	test("room to a line", () => {
		assert.approximately(lineRoom(10, 45, 0, 1, 1), 4, 1e-9);
		assert.approximately(lineRoom(5, 25, -1, 0, 1), 4, 1e-9);
		assert.strictEqual(lineRoom(10, 49.5, 0, 1, 1), 0);
		assert.strictEqual(lineRoom(10, 25, 1, 0, 1), Infinity);
	});
});
