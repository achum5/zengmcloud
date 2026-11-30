import { assert, beforeEach, describe, test, vi } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import g from "../../util/g.ts";
import { PHASE } from "../../../common/constants.ts";
import team from "../team/index.ts";

vi.mock("./setGameAttributes.ts", () => ({
	default: async (x: Record<string, unknown>) => {
		for (const [key, value] of Object.entries(x)) {
			g.setWithoutSavingToDB(key as any, value as any);
		}
	},
}));
vi.mock("./updateMeta.ts", () => ({ default: async () => {} }));
vi.mock("../../util/toUI.ts", () => ({ toUI: async () => {} }));

const { applyRealTeamInfoNow, realTeamInfoListed } =
	await import("./realTeamInfoNow.ts");

// Global Settings' Team Info put on an open league when League Settings'
// button is pressed: the teams it lists as it has them for this season, the
// rest left alone.

const SEASON = 2024;

const setup = async (meta: Record<string, unknown>) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
	const teams = [0, 1].map((tid) => ({
		...team.generate({
			tid,
			cid: 0,
			did: 0,
			region: `R${tid}`,
			name: `T${tid}`,
			abbrev: `T${tid}`,
			pop: 3,
			popRank: tid + 1,
		}),
		srID: tid === 0 ? "MIL" : "XXX",
	}));
	const teamSeasons = [0, 1].map((tid) => ({
		...team.genSeasonRow(teams[tid]!, undefined, SEASON, 20000),
		rid: tid,
	}));
	await resetCache({ teams, teamSeasons });
	idb.league = { ...mockIDBLeague(), get: async () => undefined };
	idb.meta = {
		get: async (_store: string, key: string) => meta[key],
	} as any;
};

const info = {
	MIL: {
		region: "Milwaukee",
		name: "Hawks",
		abbrev: "MLH",
		seasons: {
			2019: {
				name: "Bucks",
				abbrev: "MIL",
				court: { floorImageURL: "https://example.com/mil-wide.jpg" },
				jerseySkins: { home: "https://example.com/mil-home.png" },
			},
			2030: { name: "Future" },
		},
	},
};

describe("Team Info put on an open league", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	test("counts only the league's teams it lists", async () => {
		await setup({ realTeamInfo: info });
		assert.strictEqual(await realTeamInfoListed(), 1);
		await setup({});
		assert.strictEqual(await realTeamInfoListed(), 0);
	});

	test("puts this season's names and looks on the teams it lists, the rest left alone", async () => {
		await setup({ realTeamInfo: info });
		const t1Before = structuredClone(await idb.cache.teams.get(1));
		assert.strictEqual(await applyRealTeamInfoNow(), 1);

		const t0 = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t0.region, "Milwaukee");
		assert.strictEqual(t0.name, "Bucks");
		assert.strictEqual(t0.abbrev, "MIL");
		assert.strictEqual(
			t0.court?.floorImageURL,
			"https://example.com/mil-wide.jpg",
		);
		assert.strictEqual(
			t0.jerseySkins?.home,
			"https://example.com/mil-home.png",
		);
		// This season's row too, before the playoffs.
		const ts0 = await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			0,
			SEASON,
		]);
		assert.strictEqual(ts0?.name, "Bucks");
		assert.strictEqual(ts0?.abbrev, "MIL");
		// What the team info cache shows.
		assert.strictEqual(g.get("teamInfoCache")[0]?.abbrev, "MIL");

		assert.deepStrictEqual(await idb.cache.teams.get(1), t1Before);
	});

	test("in the playoffs, this season's row stays as it was played", async () => {
		await setup({ realTeamInfo: info });
		g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
		await applyRealTeamInfoNow();
		assert.strictEqual((await idb.cache.teams.get(0))?.name, "Bucks");
		const ts0 = await idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [
			0,
			SEASON,
		]);
		assert.strictEqual(ts0?.name, "T0");
	});

	test("no Team Info: nothing changes", async () => {
		await setup({});
		assert.strictEqual(await applyRealTeamInfoNow(), 0);
		assert.strictEqual((await idb.cache.teams.get(0))?.name, "T0");
	});
});
