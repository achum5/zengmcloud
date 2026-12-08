import { assert, test } from "vitest";
import { schoolTid } from "../../common/college.ts";
import { collegeRecapFor } from "./getPlayerRecapData.ts";

// The draft write-up's college info carries his recruitments
// (p.recruitments): class rank, offers and visits out of high school, and
// why he left a school for the portal.
test("college recap: recruiting and why he transferred", () => {
	const names: Record<number, string> = { 1: "Alpha State", 2: "Beta Tech" };
	const recap = collegeRecapFor({
		p: {
			born: { year: 2006 },
			school: { sid: 2, year0: 2025, stars: 4, recruited: true, from: [1] },
			recruitments: [
				{
					season: 2024,
					rank: 17,
					stars: 4,
					schools: [{ sid: 1, offer: 300, visit: true }, { sid: 2 }],
					moves: [],
					sid: 1,
				},
				{
					season: 2025,
					transfer: { fromSid: 1, why: ["Wants minutes"] },
					schools: [{ sid: 2, offer: 500 }],
					moves: [],
					sid: 2,
				},
				// After the draft season being written: left out.
				{ season: 2030, schools: [], moves: [] },
			],
			stats: [
				{ tid: schoolTid(1), season: 2025, gp: 30, playoffs: false },
				{ tid: schoolTid(2), season: 2026, gp: 30, playoffs: false },
			],
			awards: [],
		},
		season: 2026,
		schoolSeason: () => undefined,
		schoolName: (tid) => {
			const name = names[tid - schoolTid(0)];
			return name ? { name, abbrev: name.slice(0, 3) } : undefined;
		},
		confOf: () => undefined,
		seasonOver: () => true,
		feats: [],
	})!;
	assert.strictEqual(recap.rank, 17);
	assert.deepEqual(recap.offers, ["Alpha State"]);
	assert.deepEqual(recap.visits, ["Alpha State"]);
	assert.lengthOf(recap.transfers, 1);
	assert.include(recap.transfers[0]!, "(wants minutes)");
});
