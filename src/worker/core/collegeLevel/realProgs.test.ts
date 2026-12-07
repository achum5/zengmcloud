import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import player from "../player/index.ts";
import { keepRealTarget, steerRealProgs } from "./realProgs.ts";
import { ratingsBackToNow } from "./setup.ts";

// College Real Player Determinism (Alex, 2026-12-07): at 100% a real
// player's college progs end on his real draft-day ratings in his real
// draft year; at 0% nothing is steered.

const SEASON = 2026;
const DRAFT = 2029;

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
});

const realProspect = async () => {
	const p = player.generate(PLAYER.UNDRAFTED, 22, DRAFT, false, DEFAULT_LEVEL, {
		firstName: "Real",
		lastName: "Kid",
	} as any) as any;
	p.pid = 1;
	p.real = true;
	p.srID = "realkid01";
	p.born.year = DRAFT - 22;
	p.ratings.at(-1).season = DRAFT;
	await player.develop(p, 0);
	const draftDay = { ...p.ratings.at(-1) };
	ratingsBackToNow(p, DRAFT - SEASON);
	p.ratings.at(-1).season = SEASON;
	await player.develop(p, 0);
	return { p, draftDay };
};

const collegeYears = async (p: any, check?: (season: number) => void) => {
	for (let season = SEASON + 1; season <= DRAFT; season++) {
		g.setWithoutSavingToDB("season", season);
		await keepRealTarget(p);
		player.addRatingsRow(p);
		await player.develop(p, 1, false, DEFAULT_LEVEL);
		if (await steerRealProgs(p, season)) {
			await player.develop(p, 0);
		}
		check?.(season);
	}
};

test("at 100% he lands on his real draft-day ratings", async () => {
	g.setWithoutSavingToDB("collegeRealPlayerDeterminism", 1);
	const { p, draftDay } = await realProspect();
	const start = p.ratings.at(-1).ovr;
	assert.isBelow(start, draftDay.ovr);
	await collegeYears(p, (season) => {
		// On the path: between where he started and his draft-day ovr.
		const ovr = p.ratings.at(-1).ovr;
		assert.isAtLeast(ovr, start, `${season}`);
		assert.isAtMost(ovr, draftDay.ovr, `${season}`);
	});
	const now = p.ratings.at(-1);
	assert.strictEqual(now.season, DRAFT);
	for (const key of [
		"spd",
		"jmp",
		"ins",
		"dnk",
		"tp",
		"oiq",
		"diq",
		"drb",
		"pss",
	]) {
		assert.strictEqual(now[key], draftDay[key], key);
	}
	assert.strictEqual(now.ovr, draftDay.ovr);
});

test("at 0% nothing is steered", async () => {
	g.setWithoutSavingToDB("collegeRealPlayerDeterminism", 0);
	const { p } = await realProspect();
	assert.isFalse(await steerRealProgs(p, SEASON + 1));
});

test("placed before targets were kept: worked out from where he is", async () => {
	g.setWithoutSavingToDB("collegeRealPlayerDeterminism", 1);
	const { p, draftDay } = await realProspect();
	delete p.collegeRealTarget;
	await keepRealTarget(p);
	assert.strictEqual(p.collegeRealTarget.season, DRAFT);
	const ovr = player.ovr(p.collegeRealTarget.ratings);
	assert.isAtMost(Math.abs(ovr - draftDay.ovr), 2);
});
