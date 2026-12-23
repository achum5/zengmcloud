import { assert, describe, test } from "vitest";
import { americanToImpliedProb } from "../../../common/sportsbook.ts";
import { simulatePlayoffBracket } from "../../../common/sportsbookFutures.ts";
import { priceSeries, seriesBoardOdds, seriesLiveNow } from "./seriesLines.ts";

const TIDS: [number, number] = [4, 9];
const finalsAt = (won: [number, number], edge = 0) =>
	simulatePlayoffBracket({
		matchups: [
			{
				home: { tid: 4, cid: 0, won: won[0] },
				away: { tid: 9, cid: 1, won: won[1] },
			},
		],
		startRound: 0,
		numGamesPlayoffSeries: [7],
		ratings: new Map([[4, edge]]),
		ratingUncertainty: 0,
		hcaPoints: 3,
	}).seriesFinals[0]!;
const total = (prices: number[]) =>
	prices.reduce((sum, price) => sum + americanToImpliedProb(price), 0);

describe("series prices", () => {
	test("held as real books hold them", () => {
		for (const edge of [-4, 0, 3, 6]) {
			const { exact, games, spread, winner } = priceSeries(
				finalsAt([0, 0], edge),
			);
			for (const [a, b] of [
				[winner!.home, winner!.away],
				[spread!.home, spread!.away],
				[games!.over, games!.under],
			] as const) {
				assert.isAtLeast(total([a, b]), 1.04);
				assert.isAtMost(total([a, b]), 1.08);
			}
			assert.strictEqual(exact.length, 8);
			const sum = total(exact.map(({ americanOdds }) => americanOdds));
			assert.isAtLeast(sum, 1.13);
			assert.isAtMost(sum, 1.2);
		}
	});

	test("the longest a series can go is never on offer once it's certain", () => {
		// 3-2: it's going six at least, so only 6.5 is open.
		const at32 = priceSeries(finalsAt([3, 2]));
		assert.strictEqual(at32.games?.line, 6.5);
		assert.strictEqual(at32.exact.length, 3);
		// Game 7 is Game 7's own moneyline.
		assert.deepStrictEqual(priceSeries(finalsAt([3, 3])), {
			winner: undefined,
			spread: undefined,
			games: undefined,
			exact: [],
		});
	});

	test("a bet is only on the board at the line it has", () => {
		const prices = priceSeries(finalsAt([0, 0], 4));
		const { line } = prices.spread!;
		const odds = (tid: number, at: number) =>
			seriesBoardOdds(prices, TIDS, { on: "spread", tid, line: at });
		assert.strictEqual(odds(4, line), prices.spread!.home);
		assert.strictEqual(odds(9, -line), prices.spread!.away);
		assert.isUndefined(odds(4, line - 1));
		assert.isUndefined(odds(7, -line));
		assert.isUndefined(
			seriesBoardOdds(prices, TIDS, { on: "exact", tid: 4, games: 8 }),
		);
	});
});

test("off the board while its game is live, and all of them if that game isn't in the round", () => {
	const gate = (gid: number, tids?: [number, number]) => ({
		hidden: new Set([gid]),
		games: new Map(
			tids ? [[gid, { teams: tids.map((tid) => ({ tid })) } as any]] : [],
		),
	});
	const round = [TIDS, [1, 2]] as const;
	const one = seriesLiveNow(gate(7, [9, 4]), round);
	assert.isTrue(one(TIDS));
	assert.isFalse(one([1, 2]));
	// The round was drawn up at the live game's tip-off, or it's not known.
	assert.isTrue(seriesLiveNow(gate(7, [1, 9]), round)([1, 2]));
	assert.isTrue(seriesLiveNow(gate(7), round)([1, 2]));
	const none = { hidden: new Set<number>(), games: new Map() };
	assert.isFalse(seriesLiveNow(none, round)(TIDS));
});
