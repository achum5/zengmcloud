import { assert, describe, test } from "vitest";
import {
	hashSavedTrade,
	sameTradeKey,
	tradeTeamsOf,
} from "./hashSavedTrade.ts";
import {
	dealsWithTooFew,
	destinationOf,
	gaveIn,
	giverOf,
	mainGiver,
	tradeSides,
	withDestinations,
} from "./tradeSides.ts";
import type { TradeTeam, TradeTeams } from "./types.ts";

const t = (
	tid: number,
	pids: number[],
	dpids: number[] = [],
	to?: TradeTeam["to"],
): TradeTeam => ({
	tid,
	pids,
	pidsExcluded: [],
	dpids,
	dpidsExcluded: [],
	...(to ? { to } : undefined),
});

// 1 sends 10 to 2 and pick 100 to 3, 2 sends 20 to 3, 3 sends 30 to 1
const ROUND: TradeTeams = [
	t(1, [10], [100], { pids: { 10: 2 }, dpids: { 100: 3 } }),
	t(2, [20], [], { pids: { 20: 3 }, dpids: {} }),
	t(3, [30], [], { pids: { 30: 1 }, dpids: {} }),
];

describe("who gets what in a trade", () => {
	test("two teams get what the other gives", () => {
		assert.deepEqual(tradeSides([t(1, [10], [100]), t(2, [20])]), [
			{
				tid: 1,
				gives: { pids: [10], dpids: [100] },
				gets: { pids: [20], dpids: [] },
			},
			{
				tid: 2,
				gives: { pids: [20], dpids: [] },
				gets: { pids: [10], dpids: [100] },
			},
		]);
	});

	test("three teams get what is sent to them", () => {
		assert.deepEqual(
			tradeSides(ROUND).map(({ gets }) => gets),
			[
				{ pids: [30], dpids: [] },
				{ pids: [10], dpids: [] },
				{ pids: [20], dpids: [100] },
			],
		);
	});

	test("a piece with nowhere to go goes to the first of the others", () => {
		const teams = [t(1, [10]), t(2, [20]), t(3, [30])];
		assert.strictEqual(destinationOf(teams, teams[0]!, "pids", 10), 2);
		assert.strictEqual(destinationOf(teams, teams[2]!, "pids", 30), 1);
		// (Or to a team that isn't in it, or its own.)
		for (const tid of [1, 9]) {
			const from = t(1, [10], [], { pids: { 10: tid }, dpids: {} });
			assert.strictEqual(
				destinationOf([from, teams[1]!, teams[2]!], from, "pids", 10),
				2,
			);
		}
	});

	test("what is kept: no destinations with two teams, and only of what is in it", () => {
		const [one, two] = ROUND;
		assert.deepEqual(withDestinations([one, two]), [
			t(1, [10], [100]),
			t(2, [20]),
		]);
		const old = t(1, [10], [], { pids: { 10: 3, 11: 2 }, dpids: { 100: 3 } });
		assert.deepEqual(withDestinations([old, two, ROUND[2]!])[0]!.to, {
			pids: { 10: 3 },
			dpids: {},
		});
	});

	test("every team has to deal with two of the others", () => {
		assert.isUndefined(dealsWithTooFew([t(1, [10]), t(2, [20])]));
		assert.isUndefined(dealsWithTooFew(ROUND));
		// 3 only deals with 1
		assert.strictEqual(
			dealsWithTooFew([
				t(1, [10, 11], [], { pids: { 10: 2, 11: 3 }, dpids: {} }),
				t(2, [20], [], { pids: { 20: 1 }, dpids: {} }),
				t(3, [30], [], { pids: { 30: 1 }, dpids: {} }),
			]),
			2,
		);
	});
});

describe("a trade as a line of text", () => {
	test("two teams as it has always been", () => {
		const line = "[1,[10,12],[100],2,[20],[]]";
		assert.strictEqual(
			hashSavedTrade([t(1, [12, 10], [100]), t(2, [20])]),
			line,
		);
		assert.deepEqual(tradeTeamsOf(line), [t(1, [10, 12], [100]), t(2, [20])]);
	});

	test("three there and back", () => {
		assert.deepEqual(tradeTeamsOf(hashSavedTrade(ROUND)), ROUND);
	});

	test("the same trade whoever is first, and not if a piece goes elsewhere", () => {
		const [one, two, three] = ROUND;
		const key = sameTradeKey(hashSavedTrade(ROUND));
		assert.strictEqual(sameTradeKey(hashSavedTrade([three!, one, two])), key);
		const elsewhere = { ...one, to: { pids: { 10: 3 }, dpids: { 100: 3 } } };
		assert.notStrictEqual(
			sameTradeKey(hashSavedTrade([elsewhere, two, three!])),
			key,
		);
	});
});

describe("a trade that was made", () => {
	const event = {
		tids: [1, 2, 3],
		teams: [
			{ assets: [{ pid: 30, name: "C", contract: {} as any, fromTid: 3 }] },
			{ assets: [{ pid: 10, name: "A", contract: {} as any, fromTid: 1 }] },
			{
				assets: [
					{ pid: 20, name: "B", contract: {} as any, fromTid: 2 },
					{ dpid: 100, season: 2030, round: 1, originalTid: 1, fromTid: 1 },
				],
			},
		] as any,
	};

	test("says who gave up each piece", () => {
		assert.deepEqual(
			gaveIn(event, 1).map(({ toTid }) => toTid),
			[2, 3],
		);
		assert.strictEqual(mainGiver(event, 0), 3);
		assert.strictEqual(mainGiver(event, 2), 2);
	});

	test("one from before that could be said is between its two teams", () => {
		assert.strictEqual(giverOf([7, 8], 0, {}), 8);
		assert.strictEqual(giverOf([7, 8], 1, {}), 7);
	});
});
