import { assert, test } from "vitest";
import type { SportsbookMarket } from "../../../common/types.ts";
import { mulberry32, normalSample } from "../../../common/sportsbookOdds.ts";
import { linksIn } from "./parlayLinks.ts";
import type { SimmedGame, SimmedPlayer } from "./simGameOutcomes.ts";

// A made-up game: Ace scores the more the better his team does, Bo rebounds
// whatever happens.
const N = 500;
const random = mulberry32(3);
const list = (f: (i: number) => number) =>
	Array.from({ length: N }, (_, i) => Math.max(0, Math.round(f(i))));
const none = list(() => 0);
const form = Array.from({ length: N }, () => normalSample(random));
const noise = () => normalSample(random);
const man = (
	pid: number,
	samples: Partial<SimmedPlayer["samples"]>,
): SimmedPlayer => ({
	pid,
	name: `P${pid}`,
	tid: 0,
	samples: {
		min: none,
		pts: none,
		trb: none,
		ast: none,
		stl: none,
		blk: none,
		tp: none,
		tov: none,
		...samples,
	},
	dd: 0,
	td: 0,
});
const ace = man(1, {
	pts: list((i) => 25 + 5 * form[i]! + 4 * noise()),
	trb: list(() => 9 + 2 * noise()),
});
const bo = man(2, { trb: list(() => 8 + 3 * noise()) });
const team = (tid: number, pts: number[], players: SimmedPlayer[]) => ({
	tid,
	samples: { pts, trb: none, ast: none, tp: none },
	players,
});
const game: SimmedGame = {
	numSims: N,
	teams: [
		team(
			0,
			list((i) => 110 + 8 * form[i]! + 6 * noise()),
			[ace, bo],
		),
		team(
			1,
			list(() => 108 + 10 * noise()),
			[],
		),
	],
	overtimes: 0,
	overtimeSamples: none,
};

const ml = (pickTid: number): SportsbookMarket => ({
	type: "gameMoneyline",
	gid: 1,
	pickTid,
});
const prop = (
	pid: number,
	stat: "pts" | "trb" | "pra",
	side: "over" | "under",
): SportsbookMarket => ({
	type: "playerProp",
	gid: 1,
	pid,
	stat,
	side,
	line: 20.5,
});
const between = (a: SportsbookMarket, b: SportsbookMarket) =>
	linksIn([a, b], game)![1]![0]!;

test("picks on one number go together, or against each other, exactly", () => {
	const cover = (pickTid: number): SportsbookMarket => ({
		type: "gameSpread",
		gid: 1,
		pickTid,
		line: 4.5,
	});
	assert.strictEqual(between(ml(0), cover(0)), 1);
	assert.strictEqual(between(ml(0), cover(1)), -1);
});

test("a star's points go with his team winning, and against the other's", () => {
	const with0 = between(prop(1, "pts", "over"), ml(0));
	assert.isAbove(with0, 0.2);
	assert.strictEqual(between(prop(1, "pts", "over"), ml(1)), -with0);
	assert.strictEqual(between(prop(1, "pts", "under"), ml(0)), -with0);
	assert.isAbove(between(prop(1, "pts", "over"), prop(1, "pra", "over")), 0.85);
});

test("two that have nothing to do with each other hardly link", () => {
	assert.isBelow(
		Math.abs(between(prop(2, "trb", "over"), prop(1, "pts", "over"))),
		0.08,
	);
});

test("a double-double goes with the rebounds he needs for it", () => {
	const dd: SportsbookMarket = {
		type: "playerMilestone",
		gid: 1,
		pid: 1,
		milestone: "dd",
	};
	assert.isAbove(between(dd, prop(1, "trb", "over")), 0.9);
});

test("a man who isn't in it can't be priced", () => {
	assert.isUndefined(linksIn([ml(0), prop(9, "pts", "over")], game));
});
