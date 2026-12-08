import { assert, test } from "vitest";
import { recruitmentsFromSchool } from "./collegeRecruitments.ts";
import { schoolTid } from "./college.ts";

test("recruitments from before they were kept: high school, then each transfer", () => {
	const rows = recruitmentsFromSchool({
		school: {
			sid: 7,
			year0: 2026,
			stars: 4,
			recruited: true,
			from: [3, 5],
			joined: 2029,
			paid: [
				{ season: 2026, sid: 3, nil: 100 },
				{ season: 2027, sid: 3, nil: 120 },
				{ season: 2029, sid: 7, nil: 300 },
			],
		},
		stats: [
			{ tid: schoolTid(3), season: 2026 },
			{ tid: schoolTid(3), season: 2027 },
			{ tid: schoolTid(5), season: 2028 },
			{ tid: schoolTid(7), season: 2029 },
		],
	});
	assert.deepEqual(rows, [
		{ season: 2025, schools: [], moves: [], sid: 3, stars: 4, nil: 100 },
		{ season: 2027, transfer: { fromSid: 3 }, schools: [], moves: [], sid: 5 },
		{
			season: 2028,
			transfer: { fromSid: 5 },
			schools: [],
			moves: [],
			sid: 7,
			nil: 300,
		},
	]);
	assert.isUndefined(
		recruitmentsFromSchool({ school: { sid: 1, year0: 2020 } }),
	);
	assert.isUndefined(recruitmentsFromSchool({}));
});
