import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "../util/index.ts";
import { team } from "../core/index.ts";
import { changeTracker } from "../db/changeTracker.ts";
import { boxScoreToLiveSim } from "./liveGame.ts";
import type { Game, TeamSeason } from "../../common/types.ts";

// A replay saved before replays kept their own looks (see ReplayLooks) is
// drawn as its season's rows have the teams: the floor and uniforms Apply
// Team Info put on a past season (realLooks), not today's.

const SEASON = 2027;
const TODAY = "https://example.com/today.jpg";
const THEN = "https://example.com/2008.jpg";

const setup = async (
	realLooks: TeamSeason["realLooks"] | undefined,
	// A later season's kept look (see realLooksThen).
	later?: TeamSeason["realLooks"],
) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
	const teams = [0, 1].map((tid) =>
		team.generate({
			tid,
			cid: 0,
			did: 0,
			region: `R${tid}`,
			name: `T${tid}`,
			abbrev: `T${tid}`,
			pop: 3,
			popRank: tid + 1,
		}),
	);
	teams[0]!.court = { floorImageURL: TODAY };
	teams[0]!.jerseySkins = { home: "https://example.com/today-home.png" };
	const teamSeasons = [0, 1].map((tid) => ({
		...team.genSeasonRow(teams[tid]!, undefined, 2008, 20000),
		rid: tid,
		...(realLooks ? { realLooks } : {}),
	}));
	if (later) {
		teamSeasons.push({
			...team.genSeasonRow(teams[0]!, undefined, 2010, 20000),
			rid: 2,
			realLooks: later,
		});
	}
	await resetCache({ teams, teamSeasons });
	idb.league = mockIDBLeague();
};

const homeOf = async () => {
	const boxScore = {
		gid: 1,
		season: 2008,
		playoffs: true,
		numPeriods: 4,
		teams: [0, 1].map((tid) => ({
			tid,
			pts: 100 - tid,
			won: 60,
			lost: 22,
			players: [],
		})),
	} as unknown as Game;
	const out = await boxScoreToLiveSim({
		allStars: undefined,
		boxScore,
		confetti: false,
		playByPlay: [],
	});
	return out.initialBoxScore.teams[0];
};

describe("an old replay's floor and uniforms", () => {
	beforeEach(() => {
		changeTracker.reset();
	});

	test("as Apply Team Info has its season", async () => {
		await setup({
			court: { floorImageURL: THEN },
			jerseySkins: { home: "https://example.com/2008-home.png" },
		});
		const home = await homeOf();
		assert.strictEqual(home.court?.floorImageURL, THEN);
		assert.strictEqual(
			home.jerseySkins?.home,
			"https://example.com/2008-home.png",
		);
	});

	test("its season with no floor listed: never today's", async () => {
		await setup({});
		const home = await homeOf();
		assert.notStrictEqual(home.court?.floorImageURL, TODAY);
		assert.strictEqual(
			home.jerseySkins?.home,
			"https://example.com/today-home.png",
		);
	});

	test("a season with none kept: the next one kept after it", async () => {
		await setup(undefined, {
			court: { floorImageURL: THEN },
			jerseySkins: { home: "https://example.com/2010-home.png" },
		});
		const home = await homeOf();
		assert.strictEqual(home.court?.floorImageURL, THEN);
		assert.strictEqual(
			home.jerseySkins?.home,
			"https://example.com/2010-home.png",
		);
	});

	test("a season Apply Team Info never gave a look: today's", async () => {
		await setup(undefined);
		const home = await homeOf();
		assert.strictEqual(home.court?.floorImageURL, TODAY);
	});
});
