import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegePreseason } from "./season.ts";

// College turned on in an existing league outside a preseason (League
// Settings' Turn On College, api turnOnCollegeLevel): collegeLevel waits for
// the next preseason, so nothing college runs in a season the schools
// aren't in (2026-12-07: with collegeLevel on and no schools, the first day
// sim threw in the Top 25 poll and the season stopped there).

const realRandom = Math.random;
beforeEach(async () => {
	Math.random = makeSeededRandom(7);
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	// (No Global Settings School Info.)
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	return () => {
		Math.random = realRandom;
	};
});

test(
	"turned on mid-season: the next preseason turns it on and the schools arrive",
	{ timeout: 300_000 },
	async () => {
		g.setWithoutSavingToDB("collegeLevel", false);
		g.setWithoutSavingToDB("collegeLevelPending", true);
		await collegePreseason();
		assert.isTrue(g.get("collegeLevel"));
		assert.isFalse(!!g.get("collegeLevelPending"));
		assert.strictEqual((await idb.cache.schools.getAll()).length, 365);
		assert.strictEqual(g.get("collegeDraftFrom"), 2026);
	},
);

test("not turned on: the preseason does nothing college", async () => {
	g.setWithoutSavingToDB("collegeLevel", false);
	await collegePreseason();
	assert.isFalse(g.get("collegeLevel"));
	assert.strictEqual((await idb.cache.schools.getAll()).length, 0);
});
