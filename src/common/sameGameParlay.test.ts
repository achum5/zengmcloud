import { assert, describe, test } from "vitest";
import {
	chanceOfAll,
	groupDecimalOdds,
	linksOf,
	normalQuantile,
	parlayDecimalOdds,
	picksConflict,
} from "./sameGameParlay.ts";
import { americanToDecimal } from "./sportsbook.ts";
import { normalCdf } from "./sportsbookOdds.ts";
import type { SportsbookMarket } from "./types.ts";

const near = (a: number, b: number, within: number) =>
	assert.isAtMost(Math.abs(a - b), within, `${a} vs ${b}`);

test("normalQuantile undoes normalCdf", () => {
	for (const p of [0.002, 0.01, 0.024, 0.1, 0.5, 0.73, 0.98, 0.999]) {
		near(normalCdf(normalQuantile(p)), p, 1e-6);
	}
});

describe("chanceOfAll", () => {
	const all = (r: number) => () => r;

	test("nothing to do with each other: the product", () => {
		near(chanceOfAll([0.5, 0.4, 0.3], all(0)), 0.06, 1e-4);
	});

	test("two even legs, against the known answer", () => {
		for (const r of [-0.8, -0.3, 0.2, 0.6, 0.95]) {
			near(
				chanceOfAll([0.5, 0.5], all(r)),
				0.25 + Math.asin(r) / (2 * Math.PI),
				1e-3,
			);
		}
	});

	test("one of them settles the other", () => {
		near(chanceOfAll([0.3, 0.6], all(1)), 0.3, 1e-4);
		// Wins, but by less than the other side's 6: what's between them.
		near(chanceOfAll([0.7, 0.5], all(-1)), 0.2, 1e-3);
	});

	test("the more they go together, the likelier", () => {
		const chances = [-0.3, 0, 0.3, 0.6, 0.9].map((r) =>
			chanceOfAll([0.5, 0.45, 0.3, 0.25], all(r)),
		);
		assert.deepEqual(
			chances,
			chances.toSorted((a, b) => a - b),
		);
	});
});

describe("price", () => {
	const legs = [
		{ gid: 1, americanOdds: -110 },
		{ gid: 2, americanOdds: 150 },
		{ gid: 1, americanOdds: 105 },
	];
	const product = legs.reduce(
		(d, { americanOdds }) => d * americanToDecimal(americanOdds),
		1,
	);

	test("different games multiply", () => {
		near(parlayDecimalOdds(legs, undefined), product, 1e-9);
		near(parlayDecimalOdds(legs, [[], [0], [0, 0]]), product, 1e-9);
	});

	test("a game's own legs pay less the more they go together, and then multiply", () => {
		const links = [[], [0], [0.4, 0]];
		const d = parlayDecimalOdds(legs, links);
		assert.isBelow(d, product * 0.9);
		near(d, groupDecimalOdds(legs, [0, 2], links) * 2.5, 1e-9);
		// Hardly linked: hardly any different.
		near(parlayDecimalOdds(legs, [[], [0], [0.001, 0]]) / product, 1, 0.002);
		// The one makes the other less likely: it pays more.
		assert.isAbove(parlayDecimalOdds(legs, [[], [0], [-0.4, 0]]), product);
	});

	test("a leg that another one settles adds nothing", () => {
		// (-4.5, and to win.)
		near(
			parlayDecimalOdds(
				[
					{ gid: 1, americanOdds: -110 },
					{ gid: 1, americanOdds: -190 },
				],
				[[], [1]],
			),
			americanToDecimal(-110),
			0.01,
		);
	});

	test("without a leg, it's what the rest would have paid", () => {
		const links = [[], [0.3], [0.2, 0.5]];
		const one = [-110, 120, 140].map((americanOdds) => ({
			gid: 1,
			americanOdds,
		}));
		near(
			parlayDecimalOdds([one[0]!, one[2]!], linksOf(links, [0, 2])),
			parlayDecimalOdds([one[0]!, one[2]!], [[], [0.2]]),
			1e-9,
		);
		near(
			parlayDecimalOdds([one[1]!], linksOf(links, [1])),
			americanToDecimal(120),
			1e-9,
		);
	});
});

describe("picksConflict", () => {
	const gid = 1;
	const ml = (pickTid: number): SportsbookMarket => ({
		type: "gameMoneyline",
		gid,
		pickTid,
	});
	const spread = (pickTid: number, line: number): SportsbookMarket => ({
		type: "gameSpread",
		gid,
		pickTid,
		line,
	});
	const total = (side: "over" | "under", line: number): SportsbookMarket => ({
		type: "gameTotal",
		gid,
		side,
		line,
	});
	const team = (
		tid: number,
		side: "over" | "under",
		line: number,
		stat: "pts" | "trb" = "pts",
	): SportsbookMarket => ({ type: "teamGameProp", gid, tid, stat, side, line });
	const man = (
		stat: "pts" | "trb" | "ast" | "tp" | "pra" | "pr",
		side: "over" | "under",
		line: number,
		pid = 7,
	): SportsbookMarket => ({ type: "playerProp", gid, pid, stat, side, line });
	const doubles = (milestone: "dd" | "td", pid = 7): SportsbookMarket => ({
		type: "playerMilestone",
		gid,
		pid,
		milestone,
	});

	const FINE: Record<string, SportsbookMarket[]> = {
		"a favorite to win and to cover": [ml(1), spread(1, -6)],
		"one to win, and the other to keep it close": [ml(1), spread(2, 6)],
		"a star's points and his team -6": [
			man("pts", "over", 30.5),
			spread(1, -6),
		],
		"points over, points + rebounds + assists under": [
			man("pts", "over", 30.5),
			man("pra", "under", 45.5),
		],
		"both teams over, the total over": [
			team(1, "over", 110.5),
			team(2, "over", 104.5),
			total("over", 216.5),
		],
		"a double-double under 12.5 points": [
			doubles("dd"),
			man("pts", "under", 12.5),
		],
		"two men, one over and one under": [
			man("pts", "over", 30.5),
			man("pts", "under", 30.5, 8),
		],
		"the same rebounds line, two teams": [
			team(1, "over", 44.5, "trb"),
			team(2, "under", 44.5, "trb"),
		],
	};
	for (const [name, picks] of Object.entries(FINE)) {
		test(`fine: ${name}`, () => {
			assert.isUndefined(picksConflict(picks));
		});
	}

	const CANT: Record<string, [SportsbookMarket[], number[]]> = {
		"both teams to win": [
			[ml(1), ml(2)],
			[0, 1],
		],
		"one to win and the other -1.5": [
			[ml(1), spread(2, -1.5)],
			[0, 1],
		],
		"both sides of a spread": [
			[spread(1, -6), spread(2, 6)],
			[0, 1],
		],
		"over and under": [
			[ml(1), total("over", 210.5), total("under", 210.5)],
			[1, 2],
		],
		"his over and under": [
			[man("trb", "over", 9.5), man("trb", "under", 9.5)],
			[0, 1],
		],
		"more points than points + rebounds + assists": [
			[man("pts", "over", 30.5), man("pra", "under", 28.5)],
			[0, 1],
		],
		"six threes and under 14.5 points": [
			[man("tp", "over", 5.5), man("pts", "under", 14.5)],
			[0, 1],
		],
		"a triple-double without 10 assists or 10 rebounds": [
			[
				doubles("td"),
				man("ast", "under", 9.5),
				man("trb", "under", 9.5),
				{ ...man("pts", "under", 9.5) } as SportsbookMarket,
			],
			[0, 1, 2, 3],
		],
		"two totals that don't make the game's": [
			[
				ml(1),
				team(1, "under", 110.5),
				team(2, "under", 104.5),
				total("over", 216.5),
			],
			[1, 2, 3],
		],
	};
	for (const [name, [picks, which]] of Object.entries(CANT)) {
		test(`can't all win: ${name}`, () => {
			assert.deepEqual(picksConflict(picks), which);
		});
	}
});
