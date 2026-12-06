import { assert, describe, test } from "vitest";
import { COLLEGE_CONFERENCES } from "./collegeSchools.ts";
import {
	COLLEGE_ARENA_TIERS,
	collegeArenaTier,
	defaultCollegeSeats,
} from "./collegeArenas.ts";

describe("college arenas", () => {
	test("tiers by seats, 1 the biggest", () => {
		assert.strictEqual(collegeArenaTier(35446), 1);
		assert.strictEqual(collegeArenaTier(18000), 1);
		assert.strictEqual(collegeArenaTier(17999), 2);
		assert.strictEqual(collegeArenaTier(9314), 5);
		assert.strictEqual(collegeArenaTier(2500), 9);
		assert.strictEqual(collegeArenaTier(878), 10);
		assert.strictEqual(collegeArenaTier(undefined), 10);
		assert.strictEqual(COLLEGE_ARENA_TIERS.length, 10);
	});

	test("every built-in school has its real twin's seats, and every tier is used", () => {
		const tiers = new Set<number>();
		for (const conf of COLLEGE_CONFERENCES) {
			for (const s of conf.schools) {
				const seats = defaultCollegeSeats(s.abbrev, s.prestige);
				// (Not the made-up formula: a real arena's.)
				assert.notStrictEqual(
					seats,
					Math.round(2500 + s.prestige * 180),
					s.abbrev,
				);
				tiers.add(collegeArenaTier(seats));
			}
		}
		assert.strictEqual(tiers.size, 10);
		// Durham's real home is about 9,300 seats; Lexington's about 20,500.
		assert.strictEqual(collegeArenaTier(defaultCollegeSeats("DUR", 98)), 5);
		assert.strictEqual(collegeArenaTier(defaultCollegeSeats("LEX", 98)), 1);
		// A school added later: by prestige, as before.
		assert.strictEqual(defaultCollegeSeats("ZZZ", 50), 11500);
	});
});
