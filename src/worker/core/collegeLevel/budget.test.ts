import {
	freshSchoolSeason,
	putSchoolSeason,
} from "../../../test/college/schoolSeasons.ts";
import { assert, test } from "vitest";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import {
	autoSchoolLevel,
	schoolAttendance,
	schoolExpenseAmount,
} from "../../../common/collegeBudget.ts";
import type { School } from "../../../common/collegeTypes.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import {
	autoSchoolBudget,
	schoolBudgetOf,
	schoolGameMoney,
	schoolLevelLastThree,
	schoolRevenue,
	schoolSpending,
	updateSchoolBudget,
} from "./budget.ts";
import { NUM_GAMES } from "./schedule.ts";
import { makeSchools } from "./setup.ts";

// A school's budget (Alex 12-05): BBGM's expense levels and money for
// schools, under the league's Budget setting.

const SEASON = 2026;

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("budget", true);
	const { confs, schools } = makeSchools();
	g.setWithoutSavingToDB("collegeConfs", confs);
	await resetCache({});
	const sorted = schools.sort((a, b) => b.prestige - a.prestige);
	const big = sorted[0]!;
	const small = sorted.at(-1)!;
	for (const s of [big, small]) {
		await idb.cache.schools.put(s);
	}
	return { big, small };
};

const playSeason = async (s: School, season: number) => {
	const ss = freshSchoolSeason(season, s.sid, s.cid, s.prestige);
	ss.nilPayroll = 1000;
	for (let i = 0; i < NUM_GAMES; i++) {
		ss.won += i % 2;
		ss.lost += 1 - (i % 2);
		await schoolGameMoney(s, ss, { kind: "reg" }, i % 2 === 0);
	}
	await putSchoolSeason(ss);
	return ss;
};

test("real college money: big programs profit, small ones lose", async () => {
	const { big, small } = await setUp();
	const bigSs = await playSeason(big, SEASON);
	const smallSs = await playSeason(small, SEASON);
	const profit = (ss: typeof bigSs) => schoolRevenue(ss) - schoolSpending(ss);

	// Kentucky ~$33M, a low-major under $2M.
	assert.isAbove(schoolRevenue(bigSs), 20000);
	assert.isBelow(schoolRevenue(smallSs), 2000);
	assert.isAbove(profit(bigSs), 0);
	assert.isBelow(profit(smallSs), 0);
	assert.closeTo(bigSs.cash!, profit(bigSs), 1);
	assert.strictEqual(bigSs.expenseLevels!.games, NUM_GAMES);
	assert.isAbove(bigSs.att!, 0);
});

test("levels: 3-season average, auto level for seasons not played", async () => {
	const { big, small } = await setUp();
	const auto = autoSchoolLevel(small.facilities);
	assert.isBelow(auto, DEFAULT_LEVEL);
	assert.strictEqual(await schoolLevelLastThree(small, "coaching"), auto);

	// Coached: the coach's level counts for the seasons he spends it.
	g.setWithoutSavingToDB("collegeUserSids", [small.sid]);
	g.setWithoutSavingToDB("userSid", small.sid);
	await updateSchoolBudget({
		budgetLevels: { ...autoSchoolBudget(small), coaching: 100 },
		autoTicketPrice: true,
	});
	const s = (await idb.cache.schools.get(small.sid))!;
	assert.strictEqual(schoolBudgetOf(s).coaching, 100);
	await playSeason(s, SEASON - 1);
	const level = await schoolLevelLastThree(s, "coaching");
	assert.strictEqual(level, Math.round((100 + 2 * auto) / 3));

	// Budget off: coaching by size, the rest neutral, as before budgets.
	g.setWithoutSavingToDB("budget", false);
	assert.strictEqual(await schoolLevelLastThree(s, "coaching"), auto);
	assert.strictEqual(await schoolLevelLastThree(s, "health"), DEFAULT_LEVEL);
	assert.strictEqual(
		await schoolLevelLastThree(big, "coaching"),
		autoSchoolLevel(big.facilities),
	);
});

test("costs and crowds follow BBGM's curves", () => {
	assert.isAbove(schoolExpenseAmount(100, 50), schoolExpenseAmount(34, 50));
	assert.isAbove(schoolExpenseAmount(34, 90), schoolExpenseAmount(34, 20));
	const att = (ticketPrice: number, facilitiesLevel = DEFAULT_LEVEL) =>
		schoolAttendance({
			facilitiesLevel,
			prestige: 60,
			stadiumCapacity: 20000,
			ticketPrice,
			winPct: 0.5,
		});
	assert.isAbove(att(20), att(60));
	assert.isAbove(att(30, 90), att(30, 10));
});
