import { assert, beforeEach, describe, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { draftRatingsFromRows, schoolTid } from "../../../common/college.ts";
import type { Player } from "../../../common/types.ts";

// Draft History's "At Draft" is p.draft.ovr/pot: his ratings as the draft
// took him. A player who went to school first used to keep the numbers from
// when he was last a prospect, out of high school (Alex 12-21: Kiyan Anthony
// 28/56 "At Draft", his 2026 freshman row, drafted off his 2027 44/64).

const schoolPlayer = () => {
	g.setWithoutSavingToDB("season", 2026);
	const p = {
		pid: 0,
		...player.generate(PLAYER.UNDRAFTED, 18, 2027, false, DEFAULT_LEVEL),
	} as Player;
	p.ratings[0].season = 2026;
	p.tid = schoolTid(5);
	(p as any).school = { sid: 5, year0: 2026 };
	return p;
};

beforeEach(() => {
	resetG();
});

describe("draft numbers follow his ratings till a team takes him", () => {
	test("at school, each year's development", async () => {
		const p = schoolPlayer();
		await player.develop(p, 0);
		const first = { ovr: p.ratings[0].ovr, pot: p.ratings[0].pot };
		g.setWithoutSavingToDB("season", 2027);
		player.addRatingsRow(p);
		await player.develop(p, 1);
		const now = p.ratings.at(-1)!;
		assert.strictEqual(p.draft.ovr, now.ovr);
		assert.strictEqual(p.draft.pot, now.pot);
		assert.deepEqual(p.draft.skills, now.skills);
		assert.notDeepEqual(
			{ ovr: p.draft.ovr, pot: p.draft.pot },
			first,
			"(a year at school moved him)",
		);
	});

	test("once drafted, development leaves them be", async () => {
		const p = schoolPlayer();
		await player.develop(p, 0);
		const atDraft = { ovr: p.draft.ovr, pot: p.draft.pot };
		p.tid = 3;
		p.draft.round = 1;
		g.setWithoutSavingToDB("season", 2027);
		player.addRatingsRow(p);
		await player.develop(p, 1);
		assert.deepEqual({ ovr: p.draft.ovr, pot: p.draft.pot }, atDraft);
	});
});

describe("draftRatingsFromRows (the version 109 upgrade)", () => {
	const rows = [
		{ season: 2026, ovr: 28, pot: 56, skills: [] },
		{ season: 2027, ovr: 44, pot: 64, skills: ["3"] },
		{ season: 2028, ovr: 45, pot: 60, skills: ["3"] },
	];
	const stale = () => ({ year: 2027, ovr: 28, pot: 56, skills: [] });

	test("left school for the draft: his draft year's row", () => {
		const p = {
			tid: 2,
			school: { exit: "draft" },
			draft: stale(),
			ratings: rows,
		};
		assert.isTrue(draftRatingsFromRows(p));
		assert.deepEqual(p.draft, {
			year: 2027,
			ovr: 44,
			pot: 64,
			skills: ["3"],
		});
		assert.isFalse(draftRatingsFromRows(p), "(once)");
	});

	test("still at school: his latest row", () => {
		const p = {
			tid: schoolTid(1),
			school: {},
			draft: { ...stale(), year: 2029 },
			ratings: rows,
		};
		assert.isTrue(draftRatingsFromRows(p));
		assert.strictEqual(p.draft.ovr, 45);
	});

	test("never at school, or graduated: as they were", () => {
		for (const p of [
			{ tid: 2, draft: stale(), ratings: rows },
			{
				tid: PLAYER.RETIRED,
				school: { exit: "graduated" },
				draft: stale(),
				ratings: rows,
			},
		]) {
			assert.isFalse(draftRatingsFromRows(p));
			assert.strictEqual(p.draft.ovr, 28);
		}
	});
});
