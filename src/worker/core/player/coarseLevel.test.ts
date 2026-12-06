import { assert, describe, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { coarsenRating } from "../../../common/coarsenRating.ts";

// With the college level, Coarse Ratings can cover pro players only, college
// players only, or both. A pro who went to a school has rows from both: his
// school seasons (before his draft year) and his pro seasons.

const DRAFT = 2005;

const proFromSchool = async (level: "both" | "pro" | "college") => {
	resetG();
	g.setWithoutSavingToDB("season", DRAFT + 1);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	g.setWithoutSavingToDB("hideRatingsOnesDigitLevel", level);

	const p: any = {
		pid: 0,
		...player.generate(PLAYER.UNDRAFTED, 19, DRAFT, false, DEFAULT_LEVEL),
	};
	p.tid = 4;
	p.draft.year = DRAFT;
	p.school = { sid: 3, year0: DRAFT - 2, exit: "draft" };
	const row = p.ratings[0];
	p.ratings = [DRAFT - 1, DRAFT, DRAFT + 1].map((season, i) => ({
		...row,
		season,
		ovr: 41 + 11 * i,
		pot: 67,
	}));
	await resetCache({ players: [p] });
	const [out] = await player.formatAll(await idb.cache.players.getAll(), {
		attrs: ["pid"],
		ratings: ["season", "ovr"],
		stats: [],
		showRookies: true,
		showNoStats: true,
		fuzz: false,
	});
	return out!.ratings.map((r: any) => r.ovr);
};

describe("coarse ratings by level", () => {
	test("both: every row coarse", async () => {
		assert.deepStrictEqual(await proFromSchool("both"), [
			coarsenRating(41),
			coarsenRating(52),
			coarsenRating(63),
		]);
	});

	test("pro only: his school season exact", async () => {
		assert.deepStrictEqual(await proFromSchool("pro"), [
			41,
			coarsenRating(52),
			coarsenRating(63),
		]);
	});

	test("college only: only his school season coarse", async () => {
		assert.deepStrictEqual(await proFromSchool("college"), [
			coarsenRating(41),
			52,
			63,
		]);
	});
});
