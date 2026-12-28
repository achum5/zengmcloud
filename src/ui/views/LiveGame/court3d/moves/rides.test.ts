import { assert, test } from "vitest";
import { ridesLean, ridesLow } from "./rides.ts";

const at = (pace: number, near: number, hoop: number) =>
	ridesLow(pace, near, hoop, 0, 0, 0);

test("with his man on him he rides lower than alone, and lower yet at the basket", () => {
	for (const pace of [6, 10, 16]) {
		assert.isAbove(at(pace, 14, 0), at(pace, 3, 0) + 0.3);
		assert.isAbove(at(pace, 3, 0), at(pace, 3, 1) + 0.5);
	}
	// (Stood with it he is as tall either way.)
	assert.strictEqual(at(0, 14, 0), at(0, 3, 1));
});

test("the harder he pushes, whichever way, the lower", () => {
	const low = ridesLow(10, 6, 0.3, 0, 0, 0);
	assert.isBelow(ridesLow(10, 6, 0.3, 12, 0, 0), low - 0.3);
	assert.isBelow(ridesLow(10, 6, 0.3, 0, 12, 0), low - 0.1);
	assert.isBelow(ridesLow(10, 6, 0.3, 0, 0, 12), low - 0.3);
});

test("his chest is further over with somebody near him, most of all stood", () => {
	for (const pace of [0, 5, 10, 18]) {
		assert.isAbove(ridesLean(pace, 3, 0.5, 0), ridesLean(pace, 12, 0.5, 0) + 2);
	}
	assert.isAbove(ridesLean(0, 3, 0, 0), ridesLean(10, 3, 0, 0));
});

test("all of it goes over smoothly: no jump from one moment to the next", () => {
	for (let near = 0; near < 14; near += 0.1) {
		for (const pace of [0, 4, 9.95, 15]) {
			assert.approximately(
				at(pace, near + 0.1, 0.5),
				at(pace, near, 0.5),
				0.02,
			);
			assert.approximately(
				ridesLean(pace, near + 0.1, 0.5, 3),
				ridesLean(pace, near, 0.5, 3),
				0.2,
			);
		}
	}
});
