import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { BUILT_IN_ABBREVS } from "../../../common/collegeLogo.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { draft } from "../index.ts";
import { BBGM_COLLEGE_KEYS } from "./bbgmColleges.ts";
import { enableCollegeLevel, ROSTER_SIZE } from "./setup.ts";
import defaultColleges from "../../data/defaultColleges.ts";

// College turned on in a league with draft classes already made (Alex,
// 2026-12-07): a prospect whose College line says "Kentucky" goes to
// Kentucky, placed before the rosters are made, so every roster is still
// its usual size.

const SEASON = 2026;

beforeEach(async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	idb.league = mockIDBLeague();
});

test("every BBGM college but the three that left Division I has its school", () => {
	const names = Object.keys(defaultColleges);
	const missing = names.filter((name) => !BBGM_COLLEGE_KEYS[name]);
	assert.deepEqual(missing.sort(), [
		"Hartford",
		"St. Francis (BKN)",
		"St. Francis (PA)",
	]);
	const keys = Object.values(BBGM_COLLEGE_KEYS);
	assert.strictEqual(new Set(keys).size, keys.length);
	for (const key of keys) {
		assert.include(BUILT_IN_ABBREVS, key);
	}
});

test(
	"draft prospects go to their own colleges, rosters made around them",
	{ timeout: 300_000 },
	async () => {
		for (let year = SEASON; year < SEASON + 3; year++) {
			await draft.genPlayers(year, DEFAULT_LEVEL);
		}
		// American prospects with BBGM's colleges, every college once and
		// Kentucky a dozen times (more than one class of a roster holds).
		const names = Object.keys(BBGM_COLLEGE_KEYS);
		const prospects = await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.UNDRAFTED,
		);
		assert.isAbove(prospects.length, 150);
		for (const [i, p] of prospects.entries()) {
			p.born.loc = "Ohio, USA";
			p.college = i < 12 ? "Kentucky" : names[i % names.length]!;
			await idb.cache.players.put(p);
		}
		const before = new Map(prospects.map((p) => [p.pid, p.college]));

		g.setWithoutSavingToDB("collegeLevel", true);
		await enableCollegeLevel();

		let toCollege = 0;
		let own = 0;
		for (const [pid, college] of before) {
			const p = await idb.cache.players.get(pid);
			const key = BBGM_COLLEGE_KEYS[college];
			if (!p?.school || key === undefined) {
				continue;
			}
			toCollege += 1;
			if (BUILT_IN_ABBREVS[p.school.sid] === key) {
				own += 1;
			}
		}
		// Every one of them: none is kept back as a pro prospect.
		assert.strictEqual(toCollege, before.size);
		// All but the Kentucky ones past its places in a class.
		assert.isAbove(own / toCollege, 0.9);
		const kentucky = (await idb.cache.players.getAll()).filter(
			(p) => p.school && BUILT_IN_ABBREVS[p.school.sid] === "LEX",
		);
		for (const n of Map.groupBy(kentucky, (p) => p.school!.year0).values()) {
			assert.isAtMost(n.length, 3);
		}

		// Rosters the usual size: the prospects took places, not extra ones.
		const schools = await idb.cache.schools.getAll();
		assert.strictEqual(schools.length, 365);
		for (const s of schools) {
			const roster = await idb.cache.players.indexGetAll(
				"playersByTid",
				100000 + s.sid,
			);
			assert.isAtMost(roster.length, ROSTER_SIZE, s.abbrev);
		}
	},
);
