import { expect, test } from "vitest";
import { ratedInputs } from "./inputs.ts";

const keys = ["spd", "drb", "tp"];
const mu = [50, 55, 47];
const sd = [10, 12.5, 16];

test("each rating as spreads off the league's mean, then a 1", () => {
	expect(
		ratedInputs({ spd: 70, drb: 30, tp: 47 } as never, keys, mu, sd),
	).toEqual([2, -2, 0, 1]);
});

test("a man without ratings is all zeros: the league's ordinary man", () => {
	expect(ratedInputs(undefined, keys, mu, sd)).toEqual([0, 0, 0, 0]);
	expect(ratedInputs({} as never, keys, mu, sd)).toEqual([0, 0, 0, 0]);
});

test("a rating the game lacks is left at the mean", () => {
	expect(
		ratedInputs({ spd: 60, drb: Number.NaN } as never, keys, mu, sd),
	).toEqual([1, 0, 0, 1]);
});
