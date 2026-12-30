import { assert, beforeAll, describe, test } from "vitest";
import { resetG } from "../../../test/helpers.ts";
import { fillInFilePlayer, withPickedPlayers } from "./pickedPlayers.ts";

const how = {
	contractAmount: "1",
	contractExp: "2030",
	draftYear: "2030",
	season: 2026,
	seasonOffset: 0,
	tid: -1,
};

const file = new Blob([
	JSON.stringify({
		version: 111,
		teams: [{ tid: 0 }],
		players: Array.from({ length: 2000 }, (_, i) => ({
			firstName: `Player ${i}`,
			lastName: "",
			draft: { year: 2020 },
			ratings: [{ season: 2026 }],
			filler: "x".repeat(500),
		})),
		games: [{ gid: 0 }],
	}),
]);
const from = { file, progressID: "a" };

beforeAll(() => {
	resetG();
});

describe("fillInFilePlayer", () => {
	test("a hand-made roster file's", () => {
		const p = fillInFilePlayer(
			{
				name: "Larry Nance Jr.",
				born: { year: 1993 },
				ratings: [{ hgt: 50 }],
			},
			2017,
		);
		assert.deepEqual(p, {
			firstName: "Larry",
			lastName: "Nance Jr.",
			born: { year: 1993 },
			draft: { year: 2012 },
			ratings: [{ hgt: 50, season: 2017 }],
		});
	});

	test("nothing changes in one that has it all", () => {
		const p = {
			firstName: "Sam",
			lastName: "Hill",
			born: { year: 2000 },
			draft: { year: 2021, round: 1 },
			ratings: [{ season: 2021 }, { season: 2022 }],
		};
		assert.deepEqual(fillInFilePlayer(structuredClone(p), 2030), p);
	});
});

describe("withPickedPlayers", () => {
	test("reads the picked ones from the file, in the order they were picked", async () => {
		const { players } = await withPickedPlayers(
			{
				from,
				players: [1999, 3, 1200].map((index) => ({
					...how,
					tid: index,
					index,
				})),
			},
			{},
		);
		assert.deepEqual(
			players.map(({ p, tid }) => [p.firstName, tid]),
			[
				["Player 1999", 1999],
				["Player 3", 3],
				["Player 1200", 1200],
			],
		);
	});

	test("the same one twice is two players", async () => {
		const real = { firstName: "Real", ratings: [{ season: 2026 }] };
		for (const param of [
			{ from, players: [5, 5].map((index) => ({ ...how, index })) },
			{ players: [real, real].map((p) => ({ ...how, p })) },
		]) {
			const { players } = await withPickedPlayers(param, {});
			const [a, b] = players.map(({ p }) => p);
			assert.deepEqual(a, b);
			assert.notStrictEqual(a, b);
			assert.notStrictEqual(a.ratings[0], b.ratings[0]);
		}
	});

	test("one that isn't in the file", async () => {
		let error;
		try {
			await withPickedPlayers({ from, players: [{ ...how, index: 2000 }] }, {});
		} catch (error_) {
			error = error_;
		}
		assert.match(String(error), /The file has changed/);
	});
});
