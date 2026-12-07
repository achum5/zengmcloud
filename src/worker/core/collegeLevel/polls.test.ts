import { assert, test } from "vitest";
import { tallyBallots } from "./polls.ts";

const ballot = (first: number[]) => {
	// 25 schools: these first, then 100, 101, ... to fill.
	const out = [...first];
	for (let sid = 100; out.length < 25; sid++) {
		out.push(sid);
	}
	return out;
};

test("points 25 to 1, first-place votes, ties share a rank", () => {
	const tally = tallyBallots([
		ballot([1, 2, 3]),
		ballot([2, 1, 3]),
		ballot([3, 1, 2]),
	]);
	// 1: 25+24+24, 2: 24+25+23, 3: 23+23+25.
	assert.deepEqual(tally.sids.slice(0, 3), [1, 2, 3]);
	assert.deepEqual(tally.points.slice(0, 3), [73, 72, 71]);
	assert.deepEqual(tally.firstPlace.slice(0, 3), [1, 1, 1]);
	assert.deepEqual(tally.ranks.slice(0, 3), [1, 2, 3]);

	// Two schools level on points share the rank, the next one skips.
	const tied = tallyBallots([ballot([1, 2, 3]), ballot([2, 1, 3])]);
	assert.deepEqual(tied.ranks.slice(0, 3), [1, 1, 3]);
});

test("schools past 25th receive votes; a tie for 25th keeps them all", () => {
	const a = ballot([]);
	const b = [...a.slice(0, 24), 500];
	const tally = tallyBallots([a, b]);
	// The first 24 are level on both ballots; 124 and 500 tie for 25th.
	assert.strictEqual(tally.sids.length, 26);
	assert.deepEqual(tally.ranks.slice(-2), [25, 25]);
	assert.deepEqual(tally.others, []);

	const c = tallyBallots([a, a, b]);
	assert.strictEqual(
		tally.points.reduce((x, y) => x + y, 0),
		650,
	);
	assert.strictEqual(c.sids.length, 25);
	assert.deepEqual(c.others, [[500, 1]]);
});
