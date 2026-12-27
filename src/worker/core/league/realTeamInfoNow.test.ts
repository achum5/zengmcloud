import { assert, beforeEach, describe, test, vi } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import g from "../../util/g.ts";
import { PHASE } from "../../../common/constants.ts";
import team from "../team/index.ts";
import { PIC, prunePictures, storePicture } from "../../util/courtPictures.ts";
import type {
	LiveGamePlayByPlay,
	RealTeamInfo,
} from "../../../common/types.ts";

vi.mock("./setGameAttributes.ts", () => ({
	default: async (x: Record<string, unknown>) => {
		for (const [key, value] of Object.entries(x)) {
			g.setWithoutSavingToDB(key as any, value as any);
		}
	},
}));
vi.mock("./updateMeta.ts", () => ({ default: async () => {} }));
vi.mock("../../util/toUI.ts", () => ({ toUI: async () => {} }));

const { applyRealTeamInfoNow, realTeamInfoListed, srIDThen } =
	await import("./realTeamInfoNow.ts");

// Global Settings' Team Info put on an open league when League Settings'
// button is pressed: the teams it lists as it has them, each season the
// league has played and each saved replay as it has them that season, the
// rest left alone.

const SEASON = 2024;
const PNG = (n: number) => `data:image/png;base64,${"A".repeat(40 + n)}=`;
const GREEN: [string, string, string] = ["#00471b", "#eee1c6", "#0077c0"];
const OLD: [string, string, string] = ["#1b4400", "#ffffff", "#000000"];

const info = {
	MIL: {
		region: "Milwaukee",
		name: "Bucks",
		abbrev: "MIL",
		seasons: {
			2015: { colors: OLD, imgURL: "https://example.com/mil-old.png" },
			2019: {
				colors: GREEN,
				imgURL: "https://example.com/mil.png",
				court: { floorImageURL: "https://example.com/mil-wide.jpg" },
				jerseySkins: { home: "https://example.com/mil-home.png" },
			},
		},
	},
	OKC: {
		region: "Oklahoma City",
		name: "Thunder",
		abbrev: "OKC",
		seasons: { 2008: { colors: GREEN } },
	},
	SEA: {
		region: "Seattle",
		name: "SuperSonics",
		abbrev: "SEA",
		seasons: { 1967: { colors: OLD } },
	},
};

// Team 0 today's Bucks, team 1 today's Thunder (once Seattle); rows for
// this season and a past one each, and saved replays from both.
const setup = async (meta: Record<string, unknown>) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("phase", PHASE.PLAYOFFS);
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
		srID: tid === 0 ? "MIL" : "OKC",
	}));
	let rid = 0;
	const row = (tid: number, season: number, named: object) => ({
		...team.genSeasonRow(teams[tid]!, undefined, season, 20000),
		...named,
		rid: rid++,
	});
	const teamSeasons = [
		row(0, SEASON, {}),
		row(1, SEASON, {}),
		// A Bucks season the league renamed; a Seattle one.
		row(0, 2017, { region: "Cream City", abbrev: "CRM" }),
		row(1, 2007, { region: "Seattle", name: "Sonics", abbrev: "SEA" }),
	];
	await resetCache({ teams, teamSeasons });
	await idb.cache.games.put({
		gid: 7,
		season: 2017,
		teams: [{ tid: 0 }, { tid: 1 }],
	} as any);
	const onDisk: Record<number, LiveGamePlayByPlay> = {};
	idb.league = {
		...mockIDBLeague(),
		get: async (store: string, key: number) =>
			store === "liveGamePlayByPlay" ? onDisk[key] : undefined,
		getAllKeys: async (store: string) =>
			store === "liveGamePlayByPlay" ? Object.keys(onDisk).map(Number) : [],
	};
	idb.meta = {
		get: async (_store: string, key: string) => meta[key],
	} as any;

	// A picture of the league's own: the Bucks' old floor, on the team and
	// in a replay; and one only a Seattle replay shows.
	const oldFloor = `${PIC}${await storePicture(PNG(1))}`;
	const sonicsFloor = `${PIC}${await storePicture(PNG(2))}`;
	const t0 = (await idb.cache.teams.get(0))!;
	t0.court = { floorImageURL: oldFloor };
	await idb.cache.teams.put(t0);
	onDisk[7] = {
		gid: 7,
		season: 2017,
		playByPlay: [],
		looks: {
			players: {},
			teams: {
				0: {
					region: "Cream City",
					abbrev: "CRM",
					court: { floorImageURL: oldFloor },
				},
				1: { abbrev: "SEA", court: { floorImageURL: sonicsFloor } },
			},
			arena: {
				titles: [2017],
				titleLooks: [{ colors: GREEN }],
				retired: [],
			},
		},
	};
	// One saved this season, still only in memory.
	await idb.cache.liveGamePlayByPlay.put({
		gid: 8,
		season: SEASON,
		playByPlay: [],
		looks: {
			players: {},
			teams: { 0: { abbrev: "T0", court: { floorImageURL: oldFloor } } },
		},
	});
	return { oldFloor, sonicsFloor };
};

const rowOf = (tid: number, season: number) =>
	idb.cache.teamSeasons.indexGet("teamSeasonsByTidSeason", [tid, season]);

describe("Team Info put on an open league", () => {
	beforeEach(() => {
		changeTracker.disable();
		changeTracker.reset();
	});

	test("counts only the league's teams it lists", async () => {
		await setup({ realTeamInfo: info });
		assert.strictEqual(await realTeamInfoListed(), 2);
		await setup({});
		assert.strictEqual(await realTeamInfoListed(), 0);
	});

	test("which of its teams a team was a past season: its own, the one before a move, or its own renamed", () => {
		assert.strictEqual(srIDThen(info, "OKC", "OKC", 2010), "OKC");
		assert.strictEqual(srIDThen(info, "OKC", "SEA", 2007), "SEA");
		assert.strictEqual(srIDThen(info, "MIL", "CRM", 2017), "MIL");
		// Renamed before Team Info has it as itself: nothing fits.
		assert.isUndefined(srIDThen(info, "OKC", "XYZ", 2007));
	});

	test("the real team a franchise was that season, by the game's own abbreviation where Team Info lists none", () => {
		const listed = Object.fromEntries(
			["CAP", "WSB", "WAS", "CHA", "CHO", "SEA", "OKC", "NJN", "BRK"].map(
				(id) => [id, { seasons: { 1947: { name: id } } }],
			),
		) as unknown as RealTeamInfo;
		assert.strictEqual(srIDThen(listed, "WAS", "WAS", 1974), "CAP");
		assert.strictEqual(srIDThen(listed, "WAS", "WAS", 1980), "WSB");
		assert.strictEqual(srIDThen(listed, "WAS", "WAS", 2005), "WAS");
		assert.strictEqual(srIDThen(listed, "CHO", "CHA", 2010), "CHA");
		assert.strictEqual(srIDThen(listed, "OKC", "SEA", 1996), "SEA");
		assert.strictEqual(srIDThen(listed, "BRK", "NJ", 2003), "NJN");
		// Never moved in this league: itself.
		assert.strictEqual(srIDThen(listed, "OKC", "OKC", 1996), "OKC");
	});

	test("the teams as Team Info has them today, this season's row with them", async () => {
		await setup({ realTeamInfo: info });
		const result = await applyRealTeamInfoNow();
		assert.strictEqual(result.teams, 2);

		const t0 = (await idb.cache.teams.get(0))!;
		assert.strictEqual(t0.region, "Milwaukee");
		assert.strictEqual(t0.name, "Bucks");
		assert.deepStrictEqual(t0.colors, GREEN);
		assert.strictEqual(
			t0.court?.floorImageURL,
			"https://example.com/mil-wide.jpg",
		);
		assert.strictEqual(
			t0.jerseySkins?.home,
			"https://example.com/mil-home.png",
		);
		// This season's row too, playoffs or not.
		assert.strictEqual((await rowOf(0, SEASON))?.name, "Bucks");
		assert.strictEqual(g.get("teamInfoCache")[0]?.abbrev, "MIL");
		assert.strictEqual((await idb.cache.teams.get(1))?.name, "Thunder");
	});

	test("each past season as Team Info has the team that season", async () => {
		await setup({ realTeamInfo: info });
		await applyRealTeamInfoNow();
		const bucks2017 = (await rowOf(0, 2017))!;
		assert.strictEqual(bucks2017.region, "Milwaukee");
		assert.strictEqual(bucks2017.abbrev, "MIL");
		assert.deepStrictEqual(bucks2017.colors, OLD);
		assert.strictEqual(bucks2017.imgURL, "https://example.com/mil-old.png");
		// Seattle's season is Seattle's, not Oklahoma City's.
		const sonics = (await rowOf(1, 2007))!;
		assert.strictEqual(sonics.region, "Seattle");
		assert.strictEqual(sonics.name, "SuperSonics");
	});

	test("each saved replay as Team Info has the teams its season; a picture a replay still shows is kept", async () => {
		const { oldFloor, sonicsFloor } = await setup({ realTeamInfo: info });
		const result = await applyRealTeamInfoNow();
		assert.strictEqual(result.replays, 2);

		const old = (await idb.cache.liveGamePlayByPlay.get(7))!;
		const bucks = old.looks!.teams[0]!;
		assert.strictEqual(bucks.region, "Milwaukee");
		assert.deepStrictEqual(bucks.colors, OLD);
		// 2017: Team Info's floor for it is the one listed by then - none, so
		// the one it had.
		assert.strictEqual(bucks.court?.floorImageURL, oldFloor);
		const sonics = old.looks!.teams[1]!;
		assert.strictEqual(sonics.name, "SuperSonics");
		assert.strictEqual(sonics.court?.floorImageURL, sonicsFloor);
		// Its banner as the Bucks were in 2017.
		assert.deepStrictEqual(old.looks!.arena!.titleLooks, [
			{ colors: OLD, imgURL: "https://example.com/mil-old.png" },
		]);

		// (Its floor a picture someone uploaded: theirs, it stays - Alex
		// 2026-12-07. Its uniforms Team Info's.)
		const now = (await idb.cache.liveGamePlayByPlay.get(8))!;
		assert.strictEqual(now.looks!.teams[0]!.court?.floorImageURL, oldFloor);
		assert.strictEqual(
			now.looks!.teams[0]!.jerseySkins?.home,
			"https://example.com/mil-home.png",
		);

		// Both old floors still kept: the 2017 replay shows them.
		for (const pic of [oldFloor, sonicsFloor]) {
			assert.ok(await idb.cache.jerseySkins.get(pic.slice(PIC.length)));
		}
	});

	test("a replay saved before replays kept their looks stays as it is: its season's floor and uniforms go on the season's row", async () => {
		await setup({ realTeamInfo: info });
		const bucks = (await idb.cache.teams.get(0))!;
		await idb.cache.teamSeasons.put({
			...team.genSeasonRow(bucks, undefined, 2019, 20000),
			rid: 99,
		});
		await idb.cache.liveGamePlayByPlay.put({
			gid: 9,
			season: 2019,
			playByPlay: [],
		});
		const result = await applyRealTeamInfoNow();
		// (Only the two that kept their looks.)
		assert.strictEqual(result.replays, 2);
		assert.isUndefined((await idb.cache.liveGamePlayByPlay.get(9))!.looks);

		assert.deepStrictEqual((await rowOf(0, 2019))!.realLooks, {
			court: { floorImageURL: "https://example.com/mil-wide.jpg" },
			jerseySkins: { home: "https://example.com/mil-home.png" },
			teamInfo: true,
		});
		// Nothing listed by then: as then all the same (its stock floor).
		assert.deepStrictEqual((await rowOf(0, 2017))!.realLooks, {
			teamInfo: true,
		});
		assert.deepStrictEqual((await rowOf(1, 2007))!.realLooks, {
			teamInfo: true,
		});
		// This season's replays keep their own.
		assert.isUndefined((await rowOf(0, SEASON))!.realLooks);

		// Pressed again: no row changes.
		const puts = vi.spyOn(idb.cache.teamSeasons, "put");
		await applyRealTeamInfoNow();
		assert.strictEqual(puts.mock.calls.length, 0);
		puts.mockRestore();
	});

	test("a team's first row keeps the looks its franchise wore before the league began", async () => {
		const home = PNG(5);
		await setup({
			realTeamInfo: {
				...info,
				SEA: {
					...info.SEA,
					colors: GREEN,
					seasons: {
						1967: { colors: OLD, jerseySkins: { home } },
						// (Nothing new to wear.)
						1970: { imgURL: "https://example.com/sea.png" },
						1996: { jerseySkins: { home: "https://example.com/96.png" } },
						// (After its first row here.)
						2008: { colors: GREEN },
					},
				},
			},
		});
		await applyRealTeamInfoNow();
		const looks = (await rowOf(1, 2007))!.looksBefore!;
		assert.deepStrictEqual(
			looks.map((look) => [look.season, look.colors]),
			[
				[1968, OLD],
				[1996, OLD],
			],
		);
		assert.strictEqual(
			looks[1]!.jerseySkins!.home,
			"https://example.com/96.png",
		);
		assert.isUndefined((await rowOf(1, SEASON))!.looksBefore);
		// Its picture is the league's own, and kept.
		const id = looks[0]!.jerseySkins!.home!;
		await prunePictures([id]);
		assert.strictEqual((await idb.cache.jerseySkins.get(id))?.url, home);

		// Pressed again: no row changes.
		const puts = vi.spyOn(idb.cache.teamSeasons, "put");
		await applyRealTeamInfoNow();
		assert.strictEqual(puts.mock.calls.length, 0);
		puts.mockRestore();
	});

	test("a picture a past season's look shows is kept", async () => {
		const home = PNG(3);
		await setup({
			realTeamInfo: {
				...info,
				MIL: {
					...info.MIL,
					seasons: { ...info.MIL.seasons, 2017: { jerseySkins: { home } } },
				},
			},
		});
		await applyRealTeamInfoNow();
		const id = (await rowOf(0, 2017))!.realLooks!.jerseySkins!.home!;
		assert.strictEqual((await idb.cache.jerseySkins.get(id))?.url, home);
		await prunePictures([id]);
		assert.ok(await idb.cache.jerseySkins.get(id));
	});

	test("a picture nothing shows any more is let go", async () => {
		const { oldFloor } = await setup({ realTeamInfo: info });
		// No replay from before the new floor.
		await idb.cache.liveGamePlayByPlay.delete(8);
		(idb.league as any).getAllKeys = async () => [];
		await applyRealTeamInfoNow();
		assert.isUndefined(
			await idb.cache.jerseySkins.get(oldFloor.slice(PIC.length)),
		);
	});

	test("no Team Info: nothing changes", async () => {
		await setup({});
		assert.deepStrictEqual(await applyRealTeamInfoNow(), {
			teams: 0,
			replays: 0,
		});
		assert.strictEqual((await idb.cache.teams.get(0))?.name, "T0");
	});
});
