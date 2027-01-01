import { assert, describe, test } from "vitest";
import { CLEAR, clearOf, type InWay, nearestBy } from "./clearWay.ts";

// One man stood at (x, y), his head that high, on the way of a pass so long in the air.
const stood = (x: number, y: number, top: number, air = 0.5): InWay => {
	const looks = 12;
	return {
		air,
		looks,
		men: [
			{
				xs: new Float32Array(looks).fill(x),
				ys: new Float32Array(looks).fill(y),
				top,
			},
		],
	};
};
const at = (x: number, y: number, z: number) => ({ x, y, z });

describe("a pass past the men in its way", () => {
	test("how near it comes: through him, by him, over him", () => {
		// (Where it is at one of the looks.)
		const way = stood((20 * 5.5) / 12, 0, 6.5);
		assert(nearestBy(at(0, 0, 4), at(20, 0, 4), way) < 0.5);
		const by = nearestBy(at(0, 1.5, 4), at(20, 1.5, 4), way);
		assert(Math.abs(by - 1.5) < 0.1, `${by}`);
		assert.strictEqual(nearestBy(at(0, 0, 7), at(20, 0, 7), way), CLEAR);
		assert.strictEqual(nearestBy(at(0, 5, 4), at(20, 5, 4), way), CLEAR);
	});

	test("off the floor short of him it comes up into him, or goes on under nobody", () => {
		const low = { at: 0.3, x: 12, y: 0 };
		assert(
			nearestBy(at(0, 0, 4), at(20, 0, 3), { ...stood(15, 0, 6.5), low }) < 1,
		);
		assert.strictEqual(
			nearestBy(at(0, 0, 4), at(20, 0, 3), { ...stood(15, 4, 6.5), low }),
			CLEAR,
		);
	});

	test("nobody there, it is let go and caught the likeliest way", () => {
		const lets = [
			{ is: "side", at: at(0, 2, 4), unlike: 1 },
			{ is: "chest", at: at(0, 0, 4), unlike: 0 },
		];
		const takes = [{ is: "takes", at: at(20, 0, 4), unlike: 0 }];
		assert.deepStrictEqual(clearOf(lets, takes, stood(10, 9, 6.5)), [
			"chest",
			"takes",
		]);
	});

	test("somebody there, round him or over him, each end as it has to be", () => {
		const lets = [
			{ is: "chest", at: at(0, 0, 4), unlike: 0 },
			{ is: "side", at: at(0, 2.6, 4), unlike: 1 },
			{ is: "over", at: at(0, 0, 7.4), unlike: 2.5 },
		];
		const takes = [
			{ is: "chest", at: at(20, 0, 4), unlike: 0 },
			{ is: "reaching", at: at(20, 2.6, 4), unlike: 1 },
			{ is: "high", at: at(20, 0, 7.4), unlike: 2.5 },
		];
		assert.deepStrictEqual(clearOf(lets, takes, stood(10, 0, 6.5)), [
			"side",
			"reaching",
		]);
		const wall = stood(10, 0, 6.5);
		const men = [-3, 0, 3].map((y) => ({
			...wall.men[0]!,
			ys: new Float32Array(wall.looks).fill(y),
		}));
		assert.strictEqual(clearOf(lets, takes, { ...wall, men })[0], "over");
	});
});
