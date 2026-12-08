import { assert, beforeEach, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { userSchoolTids } from "./shownSchool.ts";
import { shownSchoolSid } from "./shownSchool.ts";
import { gameDetail } from "./sim.ts";

// A device coaching no school follows one (Alex 12-06): its games, news and
// dashboard, as a spectator's team.

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("schoolInfoCache", [
		{ region: "A" },
		{ region: "B" },
		{ region: "C" },
	] as any);
	g.setWithoutSavingToDB("collegeUserSids", []);
	g.setWithoutSavingToDB("userSid", undefined);
	g.setWithoutSavingToDB("followSid", undefined);
});

test("the coached school wins over the followed one", () => {
	assert.strictEqual(shownSchoolSid(), undefined);
	g.setWithoutSavingToDB("followSid", 2);
	assert.strictEqual(shownSchoolSid(), 2);
	g.setWithoutSavingToDB("userSid", 1);
	assert.strictEqual(shownSchoolSid(), 1);
});

test("a school that's gone isn't shown", () => {
	g.setWithoutSavingToDB("followSid", 7);
	assert.strictEqual(shownSchoolSid(), undefined);
});

test("the followed school's news pops up here, besides the coached schools'", () => {
	g.setWithoutSavingToDB("collegeUserSids", [0]);
	g.setWithoutSavingToDB("followSid", 2);
	assert.deepStrictEqual(
		[...userSchoolTids()].sort(),
		[schoolTid(0), schoolTid(2)].sort(),
	);
});

test("the followed school's games keep full box scores", () => {
	g.setWithoutSavingToDB("collegeGameDetail", "slim");
	const game = {
		kind: "reg" as const,
		homeTid: schoolTid(1),
		awayTid: schoolTid(2),
	};
	assert.strictEqual(gameDetail(game), "slim");
	g.setWithoutSavingToDB("followSid", 2);
	assert.strictEqual(gameDetail(game), "full");
});
