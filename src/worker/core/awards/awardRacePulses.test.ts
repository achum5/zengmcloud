import { assert, describe, test } from "vitest";
import type { RaceFavorite } from "../../../common/types.ts";
import { nextFavorite } from "./awardRacePulses.ts";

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
});
