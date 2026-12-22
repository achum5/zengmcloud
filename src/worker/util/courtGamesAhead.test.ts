import { assert, describe, test } from "vitest";
import { gamesLikeliestWatched } from "./courtGamesAhead.ts";

const game = (gid: number, a: number, b: number) => ({
	gid,
	teams: [{ tid: a }, { tid: b }],
});

describe("3D games staged ahead", () => {
	// (Ben's iPhone, 12-18: a league-mate's game, lower gid, staged first.)
	test("this device's own team's game first, then the one it is asked to watch", () => {
		const night = [game(36063, 4, 9), game(36064, 1, 2), game(36066, 3, 7)];
		assert.deepEqual(
			gamesLikeliestWatched(night, 3, [], 36063),
			[36066, 36063],
		);
		assert.deepEqual(gamesLikeliestWatched(night, 3, [], undefined), [36066]);
	});
	test("a league played alone: its other teams' games after", () => {
		const night = [game(10, 4, 9), game(11, 1, 2), game(12, 3, 7)];
		assert.deepEqual(
			gamesLikeliestWatched(night, 3, [3, 4], undefined),
			[12, 10],
		);
		assert.deepEqual(gamesLikeliestWatched(night, 3, [3, 4], 10), [12, 10]);
	});
	test("the games on the league's clock after its own, each once", () => {
		const night = [game(10, 4, 9), game(11, 1, 2), game(12, 3, 7)];
		assert.deepEqual(
			gamesLikeliestWatched(night, 3, [], undefined, [10, 11, 12]),
			[12, 10, 11],
		);
		assert.deepEqual(
			gamesLikeliestWatched(night, 5, [], 11, [10, 11]),
			[11, 10],
		);
	});
	test("its own team off that night: the offered game", () => {
		const night = [game(10, 4, 9)];
		assert.deepEqual(gamesLikeliestWatched(night, 3, [], 10), [10]);
		assert.deepEqual(gamesLikeliestWatched(night, 3, [], undefined), []);
	});
});
