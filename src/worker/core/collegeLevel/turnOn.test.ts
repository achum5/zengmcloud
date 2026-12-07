import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegePreseason } from "./season.ts";
import { collegeLevelPlayers } from "./players.ts";
import { nilBudgetOf } from "./athleticDirector.ts";
import { seedStartingNil } from "./setup.ts";
import { schoolSeasonNow } from "./read.ts";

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

		// Every roster starts on NIL deals (2026-12-07: all $0 before), the
		// big programs paying the most, about as a league that's been running
		// a season pays (top 25 programs ~$5-6M, the bottom 100 under $1M).
		const schools = await idb.cache.schools.getAll();
		const payroll = new Map(schools.map((s) => [s.sid, 0]));
		for (const p of await collegeLevelPlayers()) {
			if (p.school && p.school.year0 <= 2026 && !p.recruit) {
				assert.isAbove(p.school.nil ?? 0, 0);
				payroll.set(p.school.sid, payroll.get(p.school.sid)! + p.school.nil!);
			}
		}
		const byPrestige = [...schools].sort((a, b) => b.prestige - a.prestige);
		const mean = (
			list: typeof schools,
			of: (s: (typeof schools)[number]) => number,
		) => list.reduce((sum, s) => sum + of(s), 0) / list.length;
		const top = byPrestige.slice(0, 25);
		const bottom = byPrestige.slice(-100);
		const payrollOf = (s: (typeof schools)[number]) => payroll.get(s.sid)!;
		assert.isAbove(mean(top, payrollOf), 4 * mean(bottom, payrollOf));
		assert.isBelow(mean(top, payrollOf), mean(top, nilBudgetOf));
		assert.isBelow(mean(bottom, payrollOf), mean(bottom, nilBudgetOf));

		// Each school has its row for the season from the preseason, as a pro
		// team does, with its NIL payroll.
		for (const s of schools) {
			const row = await schoolSeasonNow(s.sid, 2026);
			assert.isDefined(row);
			assert.strictEqual(row!.won + row!.lost, 0);
			assert.strictEqual(row!.nilPayroll, payroll.get(s.sid));
		}

		// A league whose schools came without NIL (before 2026-12-07) gets it
		// as their first season starts; a walk-on's $0 stays.
		const players = (await collegeLevelPlayers()).filter(
			(p) => p.school && !p.recruit && p.school.year0 <= 2026,
		);
		const [old1, old2, walkOn] = players;
		delete old1!.school!.nil;
		delete old2!.school!.nil;
		walkOn!.school!.nil = 0;
		await seedStartingNil();
		assert.isAbove(old1!.school!.nil ?? 0, 0);
		assert.isAbove(old2!.school!.nil ?? 0, 0);
		assert.strictEqual(walkOn!.school!.nil, 0);
	},
);

test("not turned on: the preseason does nothing college", async () => {
	g.setWithoutSavingToDB("collegeLevel", false);
	await collegePreseason();
	assert.isFalse(g.get("collegeLevel"));
	assert.strictEqual((await idb.cache.schools.getAll()).length, 0);
});
