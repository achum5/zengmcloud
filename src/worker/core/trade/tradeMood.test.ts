import { assert, beforeEach, describe, test } from "vitest";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import processTrade from "./processTrade.ts";
import revertTrade from "./revertTrade.ts";
import { getTradeMood } from "./tradeMood.ts";
import { finishedComponent } from "../player/moodComponents.ts";
import { tradeMoodRaw } from "../../../common/tradeMood.ts";
import { getNumPlayersTradedAwayNormalized } from "../player/getNumPlayersTradedAwayNormalized.ts";

const season = () => g.get("season");

const seasonRow = async (tid: number, s = season()) =>
	(await idb.cache.teamSeasons.indexGet("teamSeasonsBySeasonTid", [s, tid]))!;

const trade = async (pids0: number[], pids1: number[]) => {
	await processTrade(
		[
			{ tid: 0, pids: pids0, pidsExcluded: [], dpids: [], dpidsExcluded: [] },
			{ tid: 1, pids: pids1, pidsExcluded: [], dpids: [], dpidsExcluded: [] },
		],
		undefined,
	);
	return (await idb.cache.events.getAll()).at(-1)!.eid as number;
};

beforeEach(async () => {
	resetG();
	(idb as any).league = undefined;
	g.setWithoutSavingToDB("numTeams", 3);
	g.setWithoutSavingToDB("numActiveTeams", 3);
	g.setWithoutSavingToDB("godMode", true);
	g.setWithoutSavingToDB("userTid", 0);
	g.setWithoutSavingToDB("userTids", [0]);

	await resetCache({
		players: [
			player.generate(0, 25, 2015, true, DEFAULT_LEVEL),
			player.generate(0, 27, 2013, true, DEFAULT_LEVEL),
			player.generate(1, 25, 2015, true, DEFAULT_LEVEL),
		],
	});
	for (const tid of [0, 1]) {
		for (const s of [season() - 2, season() - 1, season()]) {
			await idb.cache.teamSeasons.add({
				tid,
				season: s,
				numPlayersTradedAway: 0,
			} as any);
		}
	}
});

describe("trade mood", () => {
	test("each player traded away is recorded with what he added", async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const other = (await idb.cache.players.indexGetAll("playersByTid", 1))[0]!;
		const eid = await trade(
			players.map((p) => p.pid),
			[other.pid],
		);

		const row = await seasonRow(0);
		assert.strictEqual(row.tradedAway!.length, 2);
		const sum = row.tradedAway!.reduce(
			(total, entry) => total + entry.value,
			0,
		);
		assert.closeTo(row.numPlayersTradedAway, sum, 1e-12);
		for (const entry of row.tradedAway!) {
			assert.strictEqual(entry.eid, eid);
		}
		assert.strictEqual((await seasonRow(1)).tradedAway!.length, 1);
	});

	test("the screen's numbers are the mood's numbers, before and after", async () => {
		// Last season's trades, from before players were recorded
		const last = await seasonRow(0, season() - 1);
		last.numPlayersTradedAway = 12;
		await idb.cache.teamSeasons.put(last);

		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const pids = players.map((p) => p.pid);
		const projected = await getTradeMood({ pidsAway: pids, tid: 0 });
		assert.strictEqual(projected.before, 12 * 0.5);

		// The trades component as moodComponents works it out
		const mood = async () => {
			const rows = await idb.cache.teamSeasons.indexGetAll(
				"teamSeasonsByTidSeason",
				[
					[0, season() - 2],
					[0, season()],
				],
			);
			return finishedComponent(
				"trades",
				tradeMoodRaw(getNumPlayersTradedAwayNormalized(rows, season())),
				{ moodTraits: [] },
				0,
			);
		};
		assert.isBelow(projected.hitBefore, 0);
		assert.closeTo(await mood(), projected.hitBefore, 1e-12);

		const other = (await idb.cache.players.indexGetAll("playersByTid", 1))[0]!;
		await trade(pids, [other.pid]);

		const now = await getTradeMood({ breakdown: true, pidsAway: [], tid: 0 });
		assert.closeTo(now.before, projected.after, 1e-12);
		const rows = await idb.cache.teamSeasons.indexGetAll(
			"teamSeasonsByTidSeason",
			[
				[0, season() - 2],
				[0, season()],
			],
		);
		assert.closeTo(
			now.before,
			getNumPlayersTradedAwayNormalized(rows, season()),
			1e-12,
		);
		assert.closeTo(await mood(), projected.hitAfter, 1e-12);

		// Breakdown: this season itemized, last season not
		const [thisSeason, lastSeason] = now.seasons!;
		assert.strictEqual(thisSeason!.players.length, 2);
		assert.strictEqual(thisSeason!.earlierValue, 0);
		assert.strictEqual(lastSeason!.players.length, 0);
		assert.strictEqual(lastSeason!.earlierValue, 12);
	});

	test("a later season's numbers are what the mood says once it is here", async () => {
		const last = await seasonRow(0, season() - 1);
		last.numPlayersTradedAway = 24;
		await idb.cache.teamSeasons.put(last);

		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const pids = players.map((p) => p.pid);
		const { years } = await getTradeMood({ pidsAway: pids, tid: 0 });
		assert.deepEqual(
			years.map((year) => year.season),
			[season(), season() + 1, season() + 2],
		);
		assert.strictEqual(years[1]!.before, 24 * 0.25);
		assert.strictEqual(years[2]!.before, 0);

		const other = (await idb.cache.players.indexGetAll("playersByTid", 1))[0]!;
		await trade(pids, [other.pid]);
		for (const year of years) {
			g.setWithoutSavingToDB("season", year.season);
			const then = await getTradeMood({ pidsAway: [], tid: 0 });
			assert.closeTo(then.before, year.after, 1e-12);
			assert.closeTo(then.hitBefore, year.hitAfter, 1e-12);
		}
	});

	test("undo and God Mode revert take each player's own amount back", async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const other = (await idb.cache.players.indexGetAll("playersByTid", 1))[0]!;
		const eid = await trade([players[0]!.pid], [other.pid]);

		// His worth changes after the trade: the revert still takes back what
		// he added then.
		const moved = (await idb.cache.players.get(players[0]!.pid))!;
		moved.valueNoPot += 20;
		await idb.cache.players.put(moved);

		await revertTrade(eid);
		const row = await seasonRow(0);
		assert.strictEqual(row.numPlayersTradedAway, 0);
		assert.strictEqual(row.tradedAway!.length, 0);
	});

	test("undoing a trade leaves what the team was charged for since", async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const other = (await idb.cache.players.indexGetAll("playersByTid", 1))[0]!;
		const pids = players.map((p) => p.pid);
		const undo = await processTrade(
			[
				{
					tid: 0,
					pids: [pids[0]!],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
				{
					tid: 1,
					pids: [other.pid],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
			],
			undefined,
		);
		await trade([pids[1]!], []);
		const [, since] = (await seasonRow(0)).tradedAway!;

		assert.strictEqual(await undo(), true);
		const row = await seasonRow(0);
		assert.deepEqual(row.tradedAway, [since!]);
		assert.closeTo(row.numPlayersTradedAway, since!.value, 1e-12);
	});

	test("players from before itemizing get their share of the season's total", async () => {
		const players = await idb.cache.players.indexGetAll("playersByTid", 0);
		const last = await seasonRow(0, season() - 1);
		last.numPlayersTradedAway = 1.5;
		await idb.cache.teamSeasons.put(last);
		// A trade last season, logged before players were recorded
		await idb.cache.events.add({
			type: "trade",
			season: season() - 1,
			phase: 1,
			tids: [0, 1],
			pids: players.map((p) => p.pid),
			dpids: [],
			teams: [
				{ assets: [] },
				{
					assets: players.map((p) => ({
						pid: p.pid,
						name: `${p.firstName} ${p.lastName}`,
						contract: { amount: 1000, exp: season() + 1 },
						ratingsIndex: p.ratings.length - 1,
						statsIndex: 0,
					})),
				},
			],
		} as any);

		const info = await getTradeMood({ breakdown: true, pidsAway: [], tid: 0 });
		const lastSeason = info.seasons![1]!;
		assert.strictEqual(lastSeason.players.length, 2);
		let sum = 0;
		for (const p of lastSeason.players) {
			assert.isTrue(p.estimated);
			assert.strictEqual(p.toTid, 1);
			sum += p.value!;
		}
		assert.closeTo(sum, 1.5, 1e-9);
	});
});
