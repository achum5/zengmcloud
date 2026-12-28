import { assert, describe, test } from "vitest";
import type { RaceFavorite } from "../../../common/types.ts";
import { nextFavorite, pulsesToKeep } from "./awardRacePulses.ts";

const after = (
	nights: { chances: [number, number][]; settled: number }[],
	before?: RaceFavorite,
) => {
	let favorite = before;
	for (const [i, { chances, settled }] of nights.entries()) {
		favorite = nextFavorite({
			before: favorite,
			chances: new Map(chances),
			day: i + 1,
			numGames: 82,
			settled,
		});
	}
	return favorite;
};

describe("worker/core/awards/awardRacePulses", () => {
	test("nobody is a favorite off the first few nights", () => {
		assert.isUndefined(
			after([
				{ chances: [[1, 0.6]], settled: 0.07 },
				{ chances: [[2, 0.6]], settled: 0.14 },
			]),
		);
	});

	test("a new one has to be clearly ahead of the last", () => {
		const first = after([
			{
				chances: [
					[1, 0.6],
					[2, 0.2],
				],
				settled: 0.6,
			},
		])!;
		assert.deepInclude(first, { pid: 1, since: 1 });
		assert.isUndefined(first.from);
		const close = after(
			[
				{
					chances: [
						[1, 0.4],
						[2, 0.5],
					],
					settled: 0.7,
				},
			],
			first,
		);
		assert.strictEqual(close!.pid, 1);
		const passed = nextFavorite({
			before: first,
			chances: new Map([
				[1, 0.3],
				[2, 0.6],
			]),
			day: 12,
			numGames: 82,
			settled: 0.7,
		});
		assert.deepInclude(passed, { pid: 2, from: 1, since: 12 });
	});

	test("all but won is told once", () => {
		const nights = [
			{ chances: [[1, 0.5]] as [number, number][], settled: 0.6 },
			{ chances: [[1, 0.9]] as [number, number][], settled: 0.8 },
		];
		// Not in the days after his name was first told.
		assert.notProperty(after(nights), "away");
		const later = Array.from({ length: 20 }, () => nights[1]!);
		assert.deepInclude(after([...nights, ...later]), { since: 1, away: 15 });
	});

	test("a favorite's day is kept all season, the rest of an old stop is not", () => {
		const pulses = Array.from({ length: 60 }, (_, i) => ({
			season: 2027,
			day: i + 1,
			races: { mvp: [1, 2] },
			favorites: {
				mvp: { pid: i < 9 ? 1 : 2, sure: 0.5, since: i < 9 ? 5 : 10 },
				roy: { pid: 3, sure: 0.5, since: 7, ...(i >= 29 ? { away: 30 } : {}) },
			},
		}));
		// (Kept a stop at a time, as a season keeps them.)
		let kept: typeof pulses = [];
		for (const pulse of pulses) {
			kept = pulsesToKeep([...kept, pulse]) as typeof pulses;
		}
		assert.deepEqual(
			kept.map((x) => x.day),
			[5, 7, 10, 30, ...Array.from({ length: 16 }, (_, i) => 45 + i)],
		);
		assert.deepEqual(kept[0], {
			season: 2027,
			day: 5,
			races: {},
			favorites: { mvp: { pid: 1, sure: 0.5, since: 5 } },
		} as any);
		assert.deepEqual(kept.at(-1), pulses.at(-1));
	});
});
