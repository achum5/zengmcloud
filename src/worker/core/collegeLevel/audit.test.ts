import { assert, beforeEach, test, vi } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { PROS_PER_CLASS } from "./setup.ts";
import { addClassRelatives } from "./relatives.ts";

// Fixes from the college-pro audit (2026-12-08).

beforeEach(() => {
	resetG();
	g.setWithoutSavingToDB("season", 2026);
	g.setWithoutSavingToDB("collegeLevel", true);
});

test("more draft rounds don't make college classes deeper in pros", () => {
	const normal = PROS_PER_CLASS();
	g.setWithoutSavingToDB("numDraftRounds", 4);
	assert.strictEqual(PROS_PER_CLASS(), normal);
	g.setWithoutSavingToDB("forceRetireAge", 26);
	assert.strictEqual(PROS_PER_CLASS(), normal);
});

test("a high school class's likely pros get BBGM's relatives rolls", async () => {
	await resetCache({});
	const players = Array.from({ length: 30 }, (_, i) => {
		const p = player.generate(PLAYER.COLLEGE, 18, 2031, false, DEFAULT_LEVEL);
		p.value = i;
		p.college = "Somewhere";
		return p;
	});
	players[29]!.real = true;
	const spy = vi
		.spyOn(player, "addRelatives")
		.mockImplementation(async () => {});
	await addClassRelatives(players, 5);
	const rolled = spy.mock.calls.map(([p]) => p.value).sort((a, b) => a - b);
	spy.mockRestore();
	// The best five by value, the real one left out.
	assert.deepStrictEqual(rolled, [24, 25, 26, 27, 28]);
	for (const p of players.slice(24, 29)) {
		assert.strictEqual(p.college, "");
		assert.notStrictEqual((p as any).pid, undefined);
	}
});
