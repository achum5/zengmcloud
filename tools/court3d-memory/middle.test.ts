import { describe, expect, test } from "vitest";
import { middleOf, wantsAnother } from "./middle.ts";

const game = (plain: number, card = 72) => [
	{ holder: "card", most: card, line: 92 },
	{ holder: "own plain 3D", most: plain, line: 730 },
];
// The verdict, and how many games it took, of these played in turn.
const judged = (...plain: number[]) => {
	const games = [game(plain[0]!)];
	while (wantsAnother(games)) {
		games.push(game(plain[games.length]!));
	}
	return {
		games: games.length,
		over: middleOf(games).some((x) => x.most > x.line),
	};
};

describe("the phone's memory line, on the middle of up to three games", () => {
	test("one game well clear of it is enough", () => {
		expect(judged(660)).toEqual({ games: 1, over: false });
	});
	test("one over by chance is not held back (734, then 631: 2026-12-24)", () => {
		expect(judged(734, 631, 660)).toEqual({ games: 3, over: false });
	});
	test("near the line, played again: two within are enough", () => {
		expect(judged(715, 690)).toEqual({ games: 2, over: false });
	});
	test("too heavy: held back, a light game first or not", () => {
		expect(judged(768, 731)).toEqual({ games: 2, over: true });
		expect(judged(720, 768, 770)).toEqual({ games: 3, over: true });
	});
	test("what is over is told apart, holder by holder", () => {
		const games = [game(660, 95), game(740, 96)];
		expect(wantsAnother(games)).toBe(true);
		games.push(game(650, 95));
		expect(wantsAnother(games)).toBe(false);
		expect(
			middleOf(games).map((x) => [x.holder, x.most, x.most > x.line]),
		).toEqual([
			["card", 95, true],
			["own plain 3D", 660, false],
		]);
	});
	test("the middle itself, on the right side of the line after two", () => {
		expect(middleOf([game(700), game(720)])[1]!.most).toBe(720);
		expect(middleOf([game(760), game(740)])[1]!.most).toBe(740);
		expect(middleOf([game(700), game(760), game(720)])[1]!.most).toBe(720);
	});
});
