import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { proRatingsOnly } from "../../util/proCollege.ts";
import { player } from "../index.ts";
import type { Player } from "../../../common/types.ts";
import { genRosters, makeSchools } from "./setup.ts";
import { collegePreseason } from "./season.ts";
import { enterDraft } from "./draftClass.ts";

// College stage 30: a college player keeps a ratings row for every college
// season, as pros do (Alex's stage 26 card), and the pro lists still count
// only his pro rows.

const SEASON = 2026;
const NUM_SCHOOLS = 20;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(30);
	return () => {
		Math.random = realRandom;
	};
});

test(
	"a new ratings row each college season, the old ones kept",
	{ timeout: 120_000 },
	async () => {
		resetG();
		g.setWithoutSavingToDB("season", SEASON);
		g.setWithoutSavingToDB("collegeLevel", true);
		g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
		const { schools: all } = makeSchools();
		const schools = all
			.filter((_, i) => i % Math.floor(all.length / NUM_SCHOOLS) === 0)
			.slice(0, NUM_SCHOOLS);
		await resetCache({});
		for (const s of schools) {
			await idb.cache.schools.put(s);
		}
		for (const p of await genRosters(schools)) {
			await player.updateValues(p as Player);
			await idb.cache.players.add(p);
		}
		const before = new Map(
			(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE))
				.filter((p) => p.school)
				.map((p) => [p.pid, structuredClone(p.ratings)]),
		);
		assert.isAbove(before.size, 100);
		for (const rows of before.values()) {
			assert.strictEqual(rows.at(-1)!.season, SEASON);
		}

		g.setWithoutSavingToDB("season", SEASON + 1);
		await collegePreseason();

		let checked = 0;
		let changed = 0;
		for (const p of await idb.cache.players.indexGetAll(
			"playersByTid",
			PLAYER.COLLEGE,
		)) {
			const old = before.get(p.pid);
			if (!old || !p.school) {
				continue;
			}
			checked += 1;
			assert.strictEqual(p.ratings.length, old.length + 1);
			// Last season's row is as it was.
			assert.deepEqual(p.ratings.at(-2), old.at(-1));
			assert.strictEqual(p.ratings.at(-1)!.season, SEASON + 1);
			if (p.ratings.at(-1)!.ovr !== old.at(-1)!.ovr) {
				changed += 1;
			}
		}
		assert.strictEqual(checked, before.size);
		// Developed: most ovrs moved.
		assert.isAbove(changed, checked / 2);

		// Off to the draft: the pro lists start at his draft row.
		const p = (
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
		).find((p) => before.has(p.pid))!;
		enterDraft(p, "Somewhere");
		assert.strictEqual(p.draft.year, SEASON + 1);
		const pro = proRatingsOnly(p);
		assert.strictEqual(pro.ratings.length, 1);
		assert.strictEqual(pro.ratings[0]!.season, SEASON + 1);
		// A pro season later, both pro rows.
		p.ratings.push({ ...p.ratings.at(-1)!, season: SEASON + 2 });
		assert.deepEqual(
			proRatingsOnly(p).ratings.map((row) => row.season),
			[SEASON + 1, SEASON + 2],
		);

		// Done without the pros: only his last row, as before.
		const q = structuredClone(p);
		q.school!.exit = "graduated";
		assert.strictEqual(proRatingsOnly(q).ratings.length, 1);
	},
);
