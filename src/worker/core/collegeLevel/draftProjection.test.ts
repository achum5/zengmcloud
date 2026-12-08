import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import type { Player } from "../../../common/types.ts";
import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { clearDraftProjections, draftProjections } from "./draftProjection.ts";
import { getRecruits, startRecruitingClass } from "./recruiting.ts";
import { genRosters, makeSchools } from "./setup.ts";

// Recruits' projected draft years: only real picks, only years he can be
// in a draft, the same answer every time, and the best recruits the most
// often on a mock.

const SEASON = 2026;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(11);
	return () => {
		Math.random = realRandom;
	};
});

test("recruits' projected draft years", { timeout: 120_000 }, async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	// (No relatives: no database to find them in - relatives.ts.)
	g.setWithoutSavingToDB("sonRate", 0);
	g.setWithoutSavingToDB("brotherRate", 0);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	const { schools: all } = makeSchools();
	const schools = all.filter((_, i) => i % 4 === 0);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	for (const p of await genRosters(schools)) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	await startRecruitingClass();
	const recruits = await getRecruits();

	const random = Math.random;
	const proj = await draftProjections(recruits);
	assert.strictEqual(Math.random, random, "Math.random put back");
	assert.isAbove(proj.size, 0);
	const lastPick = g.get("numActiveTeams") * g.get("numDraftRounds");
	for (const x of proj.values()) {
		assert.isAtLeast(x.year, SEASON + 1);
		assert.isAtMost(x.year, SEASON + COLLEGE_SEASONS);
		assert.isAtLeast(x.pick, 1);
		assert.isAtMost(x.pick, lastPick);
	}

	// The same answer on another look (seeded per player).
	clearDraftProjections();
	const again = await draftProjections(recruits);
	assert.deepEqual([...again.entries()], [...proj.entries()]);

	// The top of the class is on mocks far more often than the bottom.
	const byRank = [...recruits].sort(
		(a, b) => a.recruit!.rank - b.recruit!.rank,
	);
	const share = (ps: typeof recruits) =>
		ps.filter((p) => proj.has(p.pid)).length / ps.length;
	const n = Math.floor(byRank.length / 4);
	assert.isAbove(share(byRank.slice(0, n)), share(byRank.slice(-n)));
});
