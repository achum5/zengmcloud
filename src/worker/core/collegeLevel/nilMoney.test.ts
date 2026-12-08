import { assert, beforeEach, test } from "vitest";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import {
	nilBudgetBase,
	nilPaidAt,
	nilPayShare,
	nilValueForPct,
	recruitNilValue,
} from "../../../common/collegeNil.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { collegePreseason } from "./season.ts";
import { collegeLevelPlayers } from "./players.ts";
import { nilBudgetOf } from "./athleticDirector.ts";
import { repriceNil } from "./nilReprice.ts";
import { offerShare } from "./recruiting.ts";
import { cpuNilShare } from "../college/util.ts";
import { schoolSeasonNow } from "./read.ts";

// College NIL in real-life money (2026-12-08): the curves, the salary cap
// scaling, a coach's offers counting as before, and a league on the old
// money repriced once.

const realRandom = Math.random;
beforeEach(async () => {
	Math.random = makeSeededRandom(11);
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	idb.meta = {
		get: async () => undefined,
		put: async () => {},
	} as any;
	await resetCache({});
	return () => {
		Math.random = realRandom;
	};
});

test("the curves: a top player about $6M at a blue blood, budgets by tier", () => {
	// The best player in college at a blue blood: about $6M (Momcilovic,
	// Bidunga 2026-27); a rotation player there near $1M; a mid-major's
	// star a few hundred thousand.
	const top = nilPaidAt(nilValueForPct(0), 98);
	assert.isAbove(top, 5500);
	assert.isBelow(top, 7000);
	assert.isAbove(nilPaidAt(nilValueForPct(0.1), 98), 900);
	assert.isBelow(nilPaidAt(nilValueForPct(0.1), 30), 500);
	// The number one recruit at a blue blood $3-5M.
	const recruit = nilPaidAt(recruitNilValue(1, 1460), 98);
	assert.isAbove(recruit, 3000);
	assert.isBelow(recruit, 5000);
	// Budgets: $20M+ at the top, about $1M at the bottom.
	assert.isAbove(nilBudgetBase(98), 20000);
	assert.isBelow(nilBudgetBase(10), 1500);
	// Steady: more money never means less.
	for (let p = 1; p <= 100; p++) {
		assert.isAtLeast(nilPayShare(p), nilPayShare(p - 1));
		assert.isAtLeast(nilBudgetBase(p), nilBudgetBase(p - 1));
	}
	for (let x = 0.01; x <= 1; x += 0.01) {
		assert.isAtMost(nilValueForPct(x), nilValueForPct(x - 0.01));
	}
});

test("a coach's offer of what a program his size pays counts as a computer school's", () => {
	for (const prestige of [5, 30, 50, 60, 75, 98]) {
		const ask = 1000;
		const share = offerShare(nilPaidAt(ask, prestige), ask, prestige);
		assert.closeTo(share, cpuNilShare(prestige), 0.02);
		// Twice as much counts more, up to 1.25.
		assert.isAbove(
			offerShare(2 * nilPaidAt(ask, prestige), ask, prestige),
			share,
		);
		assert.isAtMost(offerShare(10 * ask, ask, prestige), 1.25);
	}
});

test(
	"NIL follows the salary cap, and a league on the old money is repriced once",
	{ timeout: 300_000 },
	async () => {
		g.setWithoutSavingToDB("collegeLevel", false);
		g.setWithoutSavingToDB("collegeLevelPending", true);
		await collegePreseason();
		assert.strictEqual(g.get("collegeNilModel"), 2);

		const schools = await idb.cache.schools.getAll();
		const top = [...schools].sort((a, b) => b.prestige - a.prestige)[0]!;
		const budget = nilBudgetOf(top);
		g.setWithoutSavingToDB("salaryCap", 300000);
		assert.closeTo(nilBudgetOf(top) / budget, 2, 0.01);
		g.setWithoutSavingToDB("salaryCap", 150000);

		const payrollOf = async () => {
			const payroll = new Map<number, number>();
			for (const p of await collegeLevelPlayers()) {
				if (p.school && p.school.year0 <= 2026 && !p.recruit) {
					payroll.set(
						p.school.sid,
						(payroll.get(p.school.sid) ?? 0) + (p.school.nil ?? 0),
					);
				}
			}
			return [...payroll.values()].sort((a, b) => b - a);
		};
		const seeded = await payrollOf();
		// Real 2026-27: the top program about $25M, #25 about $15M, #100
		// about $3M, #250 about $1M.
		assert.isAbove(seeded[0]!, 18000);
		assert.isBelow(seeded[0]!, 34000);
		assert.isAbove(seeded[24]!, 10000);
		assert.isBelow(seeded[99]!, 5000);
		assert.isBelow(seeded[249]!, 2000);

		// Back to the old money (about a third of it), as a league saved
		// before the rebuild: repriced at its next college day.
		for (const p of await collegeLevelPlayers()) {
			if (p.school?.nil !== undefined) {
				p.school.nil = Math.round(p.school.nil / 3);
				await idb.cache.players.put(p);
			}
		}
		g.setWithoutSavingToDB("collegeNilModel", 1);
		await repriceNil();
		assert.strictEqual(g.get("collegeNilModel"), 2);
		const repriced = await payrollOf();
		assert.closeTo(repriced[0]! / seeded[0]!, 1, 0.1);
		assert.closeTo(repriced[99]! / seeded[99]!, 1, 0.1);
		const row = await schoolSeasonNow(top.sid, 2026);
		assert.isAbove(row!.nilPayroll!, 10000);

		// Once only.
		const before = await payrollOf();
		await repriceNil();
		assert.deepEqual(await payrollOf(), before);
	},
);
