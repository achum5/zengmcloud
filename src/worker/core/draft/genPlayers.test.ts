import { assert, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { draft } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";

test("generate 70 players for the draft", async () => {
	resetG();
	await resetCache({});
	idb.league = mockIDBLeague();
	await draft.genPlayers(g.get("season"), DEFAULT_LEVEL);
	const players = await idb.cache.players.indexGetAll(
		"playersByDraftYearRetiredYear",
		[[g.get("season")], [g.get("season"), Infinity]],
	);
	assert.strictEqual(players.length, 70); // 70 players in a draft class

	for (const p of players) {
		assert.strictEqual(p.tid, PLAYER.UNDRAFTED);
	}

	// @ts-expect-error
	idb.league = undefined;
});

// With a college level, a made-up class gets its overseas share made up at
// the draft; a real class gets none (Alex, 2026-12-09).
test("college: overseas players top up made-up classes, never real ones", async () => {
	resetG();
	await resetCache({});
	idb.league = mockIDBLeague();
	const season = g.get("season");
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeDraftFrom", season);
	g.setWithoutSavingToDB("collegeReplaceRealClasses", true);
	const classOf = async (year: number) =>
		(
			await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
		).filter((p) => p.draft.year === year);

	// A made-up class: the overseas share.
	await draft.genPlayers(season, DEFAULT_LEVEL);
	assert.strictEqual((await classOf(season)).length, 14);

	// A real class (a real overseas prospect in it): nothing added.
	g.setWithoutSavingToDB("collegeReplaceRealClasses", false);
	const real = (await classOf(season))[0]!;
	await draft.genPlayers(season + 1, DEFAULT_LEVEL);
	const nextClass = await classOf(season + 1);
	for (const p of nextClass) {
		await idb.cache.players.delete(p.pid);
	}
	real.draft.year = season + 1;
	real.real = true;
	await idb.cache.players.put(real);
	g.setWithoutSavingToDB("collegeReplaceRealClasses", true);
	await draft.genPlayers(season + 1, DEFAULT_LEVEL);
	assert.strictEqual((await classOf(season + 1)).length, 1);

	// A real class whose real players are all at school, their draft years
	// moved (college replacing real classes): still real.
	real.tid = PLAYER.COLLEGE;
	real.school = { sid: 0, year0: season + 1, stars: 3 };
	real.draft.year = season + 4;
	real.collegeRealTarget = { season: season + 1, ratings: {} };
	await idb.cache.players.put(real);
	await draft.genPlayers(season + 1, DEFAULT_LEVEL);
	assert.strictEqual((await classOf(season + 1)).length, 0);

	// Past the real data: made up again.
	await draft.genPlayers(season + 2, DEFAULT_LEVEL);
	assert.strictEqual((await classOf(season + 2)).length, 14);

	// @ts-expect-error
	idb.league = undefined;
});
