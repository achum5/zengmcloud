import { assert, describe, test } from "vitest";
import { whichSides } from "./whichSides.ts";

const games = [
	{ gid: 1, heat: 0.5 },
	{ gid: 2, heat: 0.4 },
	{ gid: 3, heat: 0.3 },
	{ gid: 4, heat: 0.2 },
	{ gid: 5, heat: 0.05 },
];

describe("ui/views/LiveGame/whichSides", () => {
	test("the most exciting of the rest", () => {
		assert.deepEqual(whichSides({ was: [], on: 1, games, many: 3 }), [2, 3, 4]);
		assert.deepEqual(whichSides({ was: [], on: 3, games, many: 1 }), [1]);
		assert.deepEqual(whichSides({ was: [], on: 1, games, many: 0 }), []);
		// (Room for one picture only: none, whenever it's asked.)
		assert.deepEqual(
			whichSides({ was: [], on: 1, games, many: 0, swap: true }),
			[],
		);
	});

	test("each keeps its place", () => {
		assert.deepEqual(
			whichSides({ was: [4, 3], on: 1, games, many: 2 }),
			[4, 3],
		);
	});

	test("one gone to changes places with the one left", () => {
		assert.deepEqual(
			whichSides({ was: [2, 3, 4], on: 3, left: 1, games, many: 3 }),
			[2, 1, 4],
		);
		// (Its game over: the best there is.)
		assert.deepEqual(
			whichSides({
				was: [3],
				on: 3,
				left: 1,
				games: games.slice(1),
				many: 1,
			}),
			[2],
		);
	});

	test("one over gives its place up", () => {
		assert.deepEqual(
			whichSides({ was: [9, 4], on: 1, games, many: 2 }),
			[2, 4],
		);
	});

	test("only those that can come up", () => {
		const may = (gid: number) => gid === 4;
		assert.deepEqual(whichSides({ was: [2], on: 1, games, many: 1, may }), [4]);
		assert.deepEqual(whichSides({ was: [2], on: 4, games, many: 1, may }), []);
	});

	test("far more in another: it has the place, when it may", () => {
		const was = [3, 5];
		assert.deepEqual(whichSides({ was, on: 1, games, many: 2 }), was);
		assert.deepEqual(
			whichSides({ was, on: 1, games, many: 2, swap: true }),
			[3, 2],
		);
		// (Only a little more: no.)
		assert.deepEqual(
			whichSides({ was: [3, 4], on: 1, games, many: 2, swap: true }),
			[3, 4],
		);
	});
});
