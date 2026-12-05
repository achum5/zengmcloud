import { assert, test } from "vitest";
import {
	COLLEGE_FINAL_ROUND,
	COLLEGE_OTHER_ROUND,
	addLegacySchoolHeadToHeads,
} from "./collegeHeadToHead.ts";

const tid = (sid: number) => 100000 + sid;

test("schools' old season-row records become a headToHeads row", () => {
	const out = addLegacySchoolHeadToHeads(
		undefined,
		2030,
		[
			{
				tid: tid(0),
				season: 2030,
				playoffRoundsWon: COLLEGE_FINAL_ROUND,
				h2h: { 1: [2, 0, 150, 140], 2: [0, 1, 60, 70] },
				h2hPost: { 1: [1, 0, 80, 70] },
			},
			{
				tid: tid(1),
				season: 2030,
				playoffRoundsWon: COLLEGE_FINAL_ROUND - 1,
				h2h: { 0: [0, 2, 140, 150] },
				h2hPost: { 0: [0, 1, 70, 80] },
			},
			// Kept none: its games come from the other side, turned around.
			{ tid: tid(2), season: 2030, playoffRoundsWon: -1 },
			{
				tid: tid(3),
				season: 2030,
				playoffRoundsWon: -1,
				h2h: { 2: [1, 0, 66, 60] },
				h2hPost: {},
			},
		],
		tid,
	);
	assert.strictEqual(out.season, 2030);
	// (Counted once, from the lower tid's side.)
	assert.deepInclude(out.regularSeason[tid(0)]![tid(1)]!, {
		won: 2,
		lost: 0,
		pts: 150,
		oppPts: 140,
	});
	assert.deepInclude(out.regularSeason[tid(0)]![tid(2)]!, {
		won: 0,
		lost: 1,
	});
	assert.deepInclude(out.regularSeason[tid(2)]![tid(3)]!, {
		won: 0,
		lost: 1,
		pts: 60,
		oppPts: 66,
	});
	// The champion and the runner-up met in the title game.
	assert.deepStrictEqual(out.playoffs[tid(0)]![tid(1)], {
		round: COLLEGE_FINAL_ROUND,
		result: "won",
		won: 1,
		lost: 0,
		pts: 80,
		oppPts: 70,
	});
	assert.isUndefined(out.playoffs[tid(2)]);
	assert.notStrictEqual(COLLEGE_OTHER_ROUND, COLLEGE_FINAL_ROUND);
});
