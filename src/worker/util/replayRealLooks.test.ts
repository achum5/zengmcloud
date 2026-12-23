import { assert, beforeEach, describe, test } from "vitest";
import { mockIDBLeague, resetCache, resetG } from "../../test/helpers.ts";
import { idb } from "../db/index.ts";
import { g } from "./index.ts";
import { team } from "../core/index.ts";
import { changeTracker } from "../db/changeTracker.ts";
import { replayTeamBugs, withRealLooks } from "./replayRealLooks.ts";
import { looksThatNight } from "../views/liveGame.ts";
import { schoolTid } from "../../common/college.ts";
import type {
	ReplayLooks,
	ScoreBugStyle,
	Team,
	TeamSeason,
} from "../../common/types.ts";

// An old replay in its season's real look (Alex 2026-12-07): Team Info's
// look that season wins over what the replay kept, but a picture someone
// uploaded stays.

const SEASON = 2027;
const sleeve = { arm: "shoot", length: "full", color: "white" } as const;
const THEN = 2008;
const bug = (image: string): ScoreBugStyle =>
	({ image, pieces: [] }) as unknown as ScoreBugStyle;
const REAL_2008 = {
	court: { floorImageURL: "https://example.com/courts/2008.jpg" },
	jerseySkins: {
		home: "https://example.com/jerseys/2008-home.png",
		away: "https://example.com/jerseys/2008-away.png",
	},
	scoreBug: bug("https://example.com/bugs/2008.png"),
	banners: { from: 1950 } as any,
	teamInfo: true as const,
};

let teams: Team[];
const setup = async (realLooks?: TeamSeason["realLooks"]) => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("numTeams", 2);
	g.setWithoutSavingToDB("numActiveTeams", 2);
	teams = [0, 1].map((tid) =>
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
	teams[0]!.court = { floorImageURL: "https://example.com/courts/today.jpg" };
	teams[0]!.scoreBug = bug("https://example.com/bugs/today.png");
	const teamSeasons = [0, 1].map((tid) => ({
		...team.genSeasonRow(teams[tid]!, undefined, THEN, 20000),
		rid: tid,
		...(realLooks && tid === 0 ? { realLooks } : {}),
	}));
	await resetCache({ teams, teamSeasons });
	idb.league = mockIDBLeague();
};

const game = (season = THEN, tids = [0, 1]) => ({
	gid: 1,
	season,
	teams: tids.map((tid) => ({ tid })),
});

// A replay that kept the stock look (a league with no Team Info yet).
const stockLooks = (tids = [0, 1]): ReplayLooks => ({
	players: {},
	teams: Object.fromEntries(
		tids.map((tid) => [tid, { region: `R${tid}`, name: `T${tid}` }]),
	),
});

describe("an old replay in its season's real look", () => {
	beforeEach(() => {
		changeTracker.reset();
	});

	test("Team Info's floor, uniforms, score bug and banners that season", async () => {
		await setup(REAL_2008);
		const looks = await withRealLooks(
			{
				...stockLooks(),
				arena: { titles: [], retired: [] },
			},
			game(),
		);
		const home = looks.teams[0]!;
		assert.strictEqual(
			home.court?.floorImageURL,
			REAL_2008.court.floorImageURL,
		);
		assert.deepEqual(home.jerseySkins, REAL_2008.jerseySkins);
		assert.deepEqual(home.scoreBug, REAL_2008.scoreBug);
		assert.deepEqual(looks.arena?.bannerStyle, REAL_2008.banners);
		// (The other team: Team Info has nothing on it that season.)
		assert.strictEqual(looks.teams[1]!.court, undefined);
		const bugs = await replayTeamBugs(game(), looks);
		assert.deepEqual(bugs[0]!.scoreBug, REAL_2008.scoreBug);
	});

	test("Team Info wins over a real look the replay kept", async () => {
		await setup(REAL_2008);
		const kept = stockLooks();
		kept.teams[0]!.court = { floorImageURL: "https://example.com/old.jpg" };
		kept.teams[0]!.jerseySkins = { home: "https://example.com/old.png" };
		kept.teams[0]!.scoreBug = null;
		const looks = await withRealLooks(kept, game());
		assert.strictEqual(
			looks.teams[0]!.court?.floorImageURL,
			REAL_2008.court.floorImageURL,
		);
		assert.deepEqual(looks.teams[0]!.jerseySkins, REAL_2008.jerseySkins);
		assert.deepEqual(looks.teams[0]!.scoreBug, REAL_2008.scoreBug);
	});

	test("the court's playoff pictures the replay kept stay on Team Info's floor", async () => {
		await setup(REAL_2008);
		const kept = stockLooks();
		const versions = {
			playoffs: {
				pictures: [
					{ image: "https://example.com/playoffs.png", pair: true as const },
				],
			},
		};
		kept.teams[0]!.court = {
			floorImageURL: "https://example.com/old.jpg",
			versions,
		};
		const looks = await withRealLooks(kept, game());
		assert.strictEqual(
			looks.teams[0]!.court?.floorImageURL,
			REAL_2008.court.floorImageURL,
		);
		assert.deepEqual(looks.teams[0]!.court?.versions, versions);
	});

	test("a picture someone uploaded stays", async () => {
		await setup(REAL_2008);
		const kept = stockLooks();
		kept.teams[0]!.court = { floorImageURL: "pic:0123456789abcdef0123" };
		kept.teams[0]!.jerseySkins = { home: "0123456789abcdef0123" };
		kept.teams[0]!.scoreBug = bug("pic:fedcba9876543210fedc");
		const looks = await withRealLooks(kept, game());
		assert.deepEqual(looks.teams[0], kept.teams[0]);
	});

	test("a picture of Team Info's own (written in, kept in the league) is replaced", async () => {
		await setup({
			...REAL_2008,
			jerseySkins: { home: "aaaa1111bbbb2222cccc" },
		});
		const kept = stockLooks();
		kept.teams[0]!.jerseySkins = { home: "aaaa1111bbbb2222cccc" };
		const looks = await withRealLooks(kept, game());
		assert.deepEqual(looks.teams[0]!.jerseySkins, {
			home: "aaaa1111bbbb2222cccc",
		});
		// (And a court with no pictures at all - the stock floor, or one
		// drawn in the editor - is Team Info's to replace.)
		kept.teams[0]!.court = { floor: "#123456" };
		const again = await withRealLooks(kept, game());
		assert.strictEqual(
			again.teams[0]!.court?.floorImageURL,
			REAL_2008.court.floorImageURL,
		);
	});

	test("a season Apply Team Info hasn't given its look: as kept", async () => {
		await setup({ court: { floorImageURL: "https://example.com/ended.jpg" } });
		const kept = stockLooks();
		const looks = await withRealLooks(kept, game());
		assert.deepEqual(looks.teams, kept.teams);
		// (Its bug: today's, as before.)
		const bugs = await replayTeamBugs(game(), looks);
		assert.deepEqual(bugs[0]!.scoreBug, teams[0]!.scoreBug);
	});

	test("Team Info listing no bug that season: none, never today's", async () => {
		const { scoreBug: _, ...noBug } = REAL_2008;
		await setup(noBug);
		const looks = await withRealLooks(stockLooks(), game());
		const bugs = await replayTeamBugs(game(), looks);
		assert.strictEqual(bugs[0]!.scoreBug, undefined);
	});

	test("this season: the team's file look over the stock one kept", async () => {
		await setup();
		const kept = stockLooks();
		const looks = await withRealLooks(kept, game(SEASON));
		assert.strictEqual(
			looks.teams[0]!.court?.floorImageURL,
			"https://example.com/courts/today.jpg",
		);
	});

	test("each man's real shoes and gear that season", async () => {
		await setup(REAL_2008);
		await idb.cache.players.put({
			pid: 7,
			tid: 0,
			stats: [],
			realShoes: { "2005": "https://example.com/shoe-2005.png", "2015": "x" },
			realGear: { "2008": { sleeve } },
		} as any);
		const kept = stockLooks();
		kept.players[7] = { realShoe: "https://example.com/today-shoe.png" };
		const looks = await withRealLooks(kept, game());
		assert.strictEqual(
			looks.players[7]!.realShoe,
			"https://example.com/shoe-2005.png",
		);
		assert.deepEqual(looks.players[7]!.realGear, { sleeve } as any);
	});

	test("a college replay: the school's School Info look", async () => {
		await setup();
		const tid = schoolTid(3);
		await idb.cache.teams.put({
			...team.generate({
				tid,
				cid: 0,
				did: 0,
				region: "Duke",
				name: "Blue Devils",
				abbrev: "DUKE",
				pop: 1,
				popRank: 1,
			}),
			court: { floorImageURL: "https://example.com/college/dur.jpg" },
			jerseySkins: { home: "https://example.com/college/dur-home.png" },
		});
		const looks = await withRealLooks(
			stockLooks([tid, 1]),
			game(2015, [tid, 1]),
		);
		assert.strictEqual(
			looks.teams[tid]!.court?.floorImageURL,
			"https://example.com/college/dur.jpg",
		);
		assert.strictEqual(
			looks.teams[tid]!.jerseySkins?.home,
			"https://example.com/college/dur-home.png",
		);
	});

	test("the replay page shows it", async () => {
		await setup(REAL_2008);
		await idb.cache.liveGamePlayByPlay.put({
			gid: 1,
			season: THEN,
			playByPlay: [],
			looks: stockLooks(),
		} as any);
		const then = await looksThatNight(1, game() as any);
		assert.strictEqual(
			then?.looks.teams[0]!.court?.floorImageURL,
			REAL_2008.court.floorImageURL,
		);
	});
});
