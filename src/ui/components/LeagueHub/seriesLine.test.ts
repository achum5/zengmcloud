import { assert, test } from "vitest";
import { seriesLine } from "./seriesLine.ts";

const abbrevs: [string, string] = ["CLE", "DET"];

test("a played game: its number and the series after it", () => {
	assert.deepStrictEqual(seriesLine({ won: [2, 0], abbrevs, toWin: 4 }), [
		"Game 2",
		"CLE leads 2-0",
	]);
	assert.deepStrictEqual(seriesLine({ won: [1, 1], abbrevs, toWin: 4 }), [
		"Game 2",
		"Series tied 1-1",
	]);
	assert.deepStrictEqual(seriesLine({ won: [3, 4], abbrevs, toWin: 4 }), [
		"Game 7",
		"DET wins 4-3",
	]);
});

test("a game still to be played: its number and the series going in", () => {
	assert.deepStrictEqual(
		seriesLine({ won: [2, 0], abbrevs, toWin: 4, upcoming: true }),
		["Game 3", "CLE leads 2-0"],
	);
	assert.deepStrictEqual(
		seriesLine({ won: [3, 3], abbrevs, toWin: 4, upcoming: true }),
		["Game 7", "Series tied 3-3"],
	);
	assert.deepStrictEqual(
		seriesLine({ won: [0, 1], abbrevs, toWin: 4, upcoming: true }),
		["Game 2", "DET leads 1-0"],
	);
	assert.deepStrictEqual(
		seriesLine({ won: [0, 0], abbrevs, toWin: 4, upcoming: true }),
		["Game 1", undefined],
	);
});

test("nothing for a one-game round or an unknown one", () => {
	assert.strictEqual(seriesLine({ won: [0, 0], abbrevs, toWin: 1 }), undefined);
	assert.strictEqual(
		seriesLine({ won: [0, 0], abbrevs, toWin: undefined, upcoming: true }),
		undefined,
	);
});
