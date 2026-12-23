import { assert, describe, test } from "vitest";
import {
	gradeSeriesPick,
	possibleFinals,
	seriesPickWins,
	type SeriesMarket,
	type SeriesPick,
} from "./seriesBets.ts";
import { parlayConflict } from "./sportsbook.ts";
import { simulatePlayoffBracket } from "./sportsbookFutures.ts";
import type { SportsbookMarket } from "./types.ts";

const TIDS: [number, number] = [4, 9];

describe("grading a series pick", () => {
	test("every final a series can still have", () => {
		assert.strictEqual(possibleFinals(7, [0, 0]).length, 8);
		assert.strictEqual(possibleFinals(5, [0, 0]).length, 6);
		assert.deepStrictEqual(possibleFinals(7, [3, 2]), [
			[4, 2],
			[4, 3],
			[3, 4],
		]);
		assert.deepStrictEqual(possibleFinals(7, [4, 1]), [[4, 1]]);
	});

	test("decided as soon as how it stands decides it", () => {
		const grade = (pick: SeriesPick, a: number, b: number) =>
			gradeSeriesPick(pick, TIDS, 7, [a, b]);
		assert.strictEqual(grade({ on: "winner", tid: 9 }, 3, 3), undefined);
		assert.strictEqual(grade({ on: "winner", tid: 9 }, 3, 4), "won");
		assert.strictEqual(grade({ on: "winner", tid: 4 }, 3, 4), "lost");

		const over: SeriesPick = { on: "games", side: "over", line: 5.5 };
		const under: SeriesPick = { on: "games", side: "under", line: 5.5 };
		assert.strictEqual(grade(over, 3, 1), undefined);
		assert.strictEqual(grade(over, 3, 2), "won");
		assert.strictEqual(grade(under, 3, 2), "lost");
		assert.strictEqual(grade(under, 4, 1), "won");

		const cover: SeriesPick = { on: "spread", tid: 4, line: -1.5 };
		assert.strictEqual(grade(cover, 3, 2), undefined);
		assert.strictEqual(grade(cover, 3, 3), "lost");
		assert.strictEqual(grade(cover, 4, 2), "won");
		assert.strictEqual(grade({ on: "spread", tid: 9, line: 1.5 }, 3, 3), "won");

		const inSix: SeriesPick = { on: "exact", tid: 4, games: 6 };
		assert.strictEqual(grade(inSix, 3, 2), undefined);
		assert.strictEqual(grade(inSix, 1, 3), "lost");
		assert.strictEqual(grade(inSix, 4, 2), "won");
		assert.strictEqual(grade(inSix, 2, 4), "lost");
	});
});

describe("a series' chances", () => {
	const team = (tid: number, won: number) => ({ tid, cid: 0, won });
	const run = (
		won: [number, number],
		extra: Partial<Parameters<typeof simulatePlayoffBracket>[0]> = {},
	) =>
		simulatePlayoffBracket({
			matchups: [
				{ home: team(4, won[0]), away: team(9, won[1]) },
				{ home: team(1, 0), away: team(2, 0) },
			],
			startRound: 0,
			numGamesPlayoffSeries: [7, 7],
			ratings: new Map([
				[4, 3],
				[9, -1],
				[1, 0],
				[2, 0],
			]),
			ratingsByDay: new Map([[4, [-4, -4, 3]]]),
			hcaPoints: 4,
			ratingUncertainty: 2,
			iterations: 128,
			...extra,
		});

	test("its finals add up to one, and to the series' own chance", () => {
		for (const won of [
			[0, 0],
			[2, 1],
			[3, 3],
		] as [number, number][]) {
			const r = run(won);
			const series = r.seriesFinals.find(({ tids }) => tids[0] === 4)!;
			let total = 0;
			let first = 0;
			for (const { prob, score } of series.finals) {
				total += prob;
				if (seriesPickWins({ on: "winner", tid: 4 }, TIDS, score)) {
					first += prob;
				}
			}
			assert.approximately(total, 1, 1e-9);
			assert.approximately(first, r.seriesProb.get(4)!, 1e-9);
		}
	});

	test("two even teams on a neutral floor: 1/8, 1/4, 5/16, 5/16", () => {
		const r = simulatePlayoffBracket({
			matchups: [{ home: team(4, 0), away: team(9, 0) }],
			startRound: 0,
			numGamesPlayoffSeries: [7],
			ratings: new Map(),
			ratingUncertainty: 0,
		});
		const inGames = (n: number) =>
			r.seriesFinals[0]!.finals.reduce(
				(sum, { prob, score }) =>
					score[0] + score[1] === n ? sum + prob : sum,
				0,
			);
		for (const [n, p] of [
			[4, 1 / 8],
			[5, 1 / 4],
			[6, 5 / 16],
			[7, 5 / 16],
		] as const) {
			assert.approximately(inGames(n), p, 1e-9);
		}
	});

	test("none for a series over, waiting on the play-in, or a single game", () => {
		assert.deepStrictEqual(
			run([4, 1]).seriesFinals.map(({ tids }) => tids),
			[[1, 2]],
		);
		assert.deepStrictEqual(
			run([0, 0], { numGamesPlayoffSeries: [1, 1] }).seriesFinals,
			[],
		);
	});
});

test("what a series can't go in a parlay with", () => {
	const series = (tids: [number, number], nextGid = 50): SeriesMarket => ({
		type: "series",
		season: 2026,
		tids,
		pick: { on: "winner", tid: tids[0] },
		nextGid,
	});
	const total = (gid: number): SportsbookMarket => ({
		type: "gameTotal",
		gid,
		side: "over",
		line: 210.5,
	});
	const a = series([4, 9]);
	assert.strictEqual(parlayConflict([a, series([1, 2], 51)]), undefined);
	assert.strictEqual(parlayConflict([a, total(51)]), undefined);
	assert.isString(parlayConflict([a, total(50)]));
	assert.isString(
		parlayConflict([a, { ...a, pick: { on: "exact", tid: 9, games: 6 } }]),
	);
	for (const pickTid of [4, 9]) {
		assert.isString(
			parlayConflict([a, { type: "champion", season: 2026, pickTid }]),
		);
	}
	assert.isUndefined(
		parlayConflict([a, { type: "champion", season: 2026, pickTid: 1 }]),
	);
});
