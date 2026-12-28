import { assert, describe, test } from "vitest";
import {
	getListedRatings,
	getListedSeasons,
	PlayerListBuilder,
} from "./playerList.ts";

const listOf = (...players: any[]) => {
	const builder = new PlayerListBuilder();
	for (const p of players) {
		builder.add(p);
	}
	return builder.done();
};

const player = (extra: object = {}) => ({
	firstName: "Sam",
	lastName: "Hill",
	born: { year: 2000 },
	tid: 3,
	ratings: [
		{ season: 2020, pos: "G", ovr: 40, pot: 60, skills: ["B"] },
		{ season: 2021, pos: "PG", ovr: 50, pot: 62, skills: ["B", "Ps"] },
		// (Hurt during the season.)
		{ season: 2021, pos: "PG", ovr: 48, pot: 60, skills: ["B"] },
	],
	...extra,
});

describe("PlayerListBuilder", () => {
	test("has each player's name, team, age and ratings", () => {
		const list = listOf(
			player(),
			player({
				firstName: "Al",
				tid: -1,
				ratings: [{ season: 2019, pos: "C", ovr: 70, pot: 71, skills: [] }],
			}),
		);

		assert.strictEqual(list.length, 2);
		assert.deepEqual(list.firstNames, ["Sam", "Al"]);
		assert.deepEqual(list.lastNames, ["Hill", "Hill"]);
		assert.deepEqual(list.tids, [3, -1]);
		assert.deepEqual(list.bornYears, [2000, 2000]);
		assert.deepEqual(list.seasons, [2021, 2019]);

		assert.deepEqual(getListedSeasons(list, 0), [2020, 2021]);
		assert.deepEqual(getListedSeasons(list, 1), [2019]);
		assert.deepEqual(getListedRatings(list, 0, 2020), {
			found: true,
			pos: "G",
			ovr: 40,
			pot: 60,
			skills: ["B"],
		});
		assert.strictEqual(getListedRatings(list, 0, 2021).ovr, 48);
		assert.strictEqual(getListedRatings(list, 1, 2019).ovr, 70);
	});

	test("no ratings from that season: the last ones", () => {
		const list = listOf(player(), player());
		const ratings = getListedRatings(list, 1, 2019);
		assert.strictEqual(ratings.found, false);
		assert.strictEqual(ratings.ovr, 48);
	});

	test("a hand-made file without ovr, pot, pos or skills", () => {
		const list = listOf(player({ ratings: [{ season: 2020, hgt: 50 }] }));
		assert.deepEqual(getListedRatings(list, 0, 2020), {
			found: true,
			pos: undefined,
			ovr: undefined,
			pot: undefined,
			skills: undefined,
		});
	});

	test("exported as of a season: that one, and his team then", () => {
		const stats = [
			{ season: 2020, tid: 7 },
			{ season: 2020, tid: 8 },
			{ season: 2021, tid: 9 },
		];
		const list = listOf(
			player({ exportedSeason: 2020, stats }),
			player({ exportedSeason: 2019, stats }),
			player({ stats }),
		);
		assert.deepEqual(list.seasons, [2020, 2019, 2021]);
		assert.deepEqual([...list.exportedTids], [[0, 8]]);
	});

	test("injuries, only of those who have one", () => {
		const injury = { type: "Broken Leg", gamesRemaining: 20 };
		const list = listOf(
			player({ injury: { type: "Healthy", gamesRemaining: 0 } }),
			player({ injury }),
			player(),
		);
		assert.deepEqual([...list.injuries], [[1, injury]]);
	});

	test("the contract he had, in the format of each file", () => {
		const contracts = [
			{
				tid: 3,
				start: 2020,
				amounts: [1000, 2000, 3000],
				type: "unknown",
			},
		];
		const legacy = {
			contract: { amount: 5000, exp: 2023 },
			salaries: [{ season: 2020, amount: 750 }],
		};
		const list = listOf(
			player({ contracts: [], contractDemand: { amount: 900, exp: 2022 } }),
			player(legacy),
			player({ ...legacy, exportedSeason: 2020 }),
			player(),
			player({ contracts: contracts.slice(1) }),
		);
		assert.deepEqual(
			[...list.contracts],
			[
				[0, { amount: 900, exp: 2022 }],
				[1, { amount: 5000, exp: 2023 }],
				[2, { amount: 750, exp: undefined }],
			],
		);
	});
});
