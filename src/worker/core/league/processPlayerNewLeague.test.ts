import { assert, beforeEach, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { range } from "../../../common/utils.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import processPlayerNewLeague from "./processPlayerNewLeague.ts";

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", 2026);
});

const processed = async (tid: number) => {
	const p = player.generate(tid, 20, 2026, false, DEFAULT_LEVEL);
	return processPlayerNewLeague({
		p,
		activeTids: range(30),
		hasRookieContracts: true,
		noStartingInjuries: false,
		realPlayerPhotos: undefined,
		scoutingLevel: DEFAULT_LEVEL,
		version: undefined,
	});
};

// A league file with college (Alex's League 38, 2026-12-07): a school's
// players stay at their school, not free agents like those of a team the
// league doesn't have.
test("a school's players stay at their school when a league file is loaded", async () => {
	assert.strictEqual((await processed(100003)).tid, 100003);
	assert.strictEqual((await processed(45)).tid, PLAYER.FREE_AGENT);
	assert.strictEqual((await processed(7)).tid, 7);
});
