import { assert, beforeAll, describe, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { last } from "../../../common/utils.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { player, team, trade } from "../index.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	dealEvenness,
	evaluateDeal,
	evenDeal,
	rosterLimitIssue,
} from "./fairDeal.ts";
import type { TradeTeams } from "../../../common/types.ts";

const NUM_TEAMS = 30;
const A = 4;
const B = 21;

const pidsOf = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid))
		.toSorted((x, y) => y.value - x.value)
		.map((p) => p.pid);
const dpidsOf = async (tid: number) =>
	(await idb.cache.draftPicks.indexGetAll("draftPicksByTid", tid)).map(
		(dp) => dp.dpid,
	);

beforeAll(async () => {
	resetG();
	g.setWithoutSavingToDB("userTids", [A, B]);
	g.setWithoutSavingToDB("userTid", A);
	const season = g.get("season");

	// A fixed spread of values, so the test is the same every run.
	const players = [];
	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		for (let i = 0; i < 13; i++) {
			const p = player.generate(
				tid,
				22 + ((i * 3 + tid) % 12),
				season - 5,
				true,
				DEFAULT_LEVEL,
			);
			const value = 38 + tid * 0.4 + ((i * 7 + tid * 3) % 13) * 2.2;
			last(p.ratings).ovr = Math.round(value);
			p.value = value;
			p.valueNoPot = value;
			players.push(p);
		}
	}
	for (let i = 0; i < NUM_TEAMS * 2 + 10; i++) {
		const p = player.generate(
			PLAYER.UNDRAFTED,
			19,
			season,
			false,
			DEFAULT_LEVEL,
		);
		p.value = 73.5 - 17.5 * Math.sqrt(i / 60);
		players.push(p);
	}

	await resetCache({
		players,
		teams: helpers.getTeamsDefault().map(team.generate),
	});
	idb.league = mockIDBLeague();
	local.playerOvrMeanStdStale = true;

	for (let tid = 0; tid < NUM_TEAMS; tid++) {
		for (let round = 1; round <= 2; round++) {
			for (const s of [season, season + 1]) {
				await idb.cache.draftPicks.add({
					tid,
					originalTid: tid,
					round,
					pick: 0,
					season: s,
				});
			}
		}
	}
});

const deal = (
	pids0: number[],
	dpids0: number[],
	pids1: number[],
	dpids1: number[],
): TradeTeams => [
	{ tid: A, pids: pids0, pidsExcluded: [], dpids: dpids0, dpidsExcluded: [] },
	{ tid: B, pids: pids1, pidsExcluded: [], dpids: dpids1, dpidsExcluded: [] },
];

describe("neutral valuation", () => {
	test("is the same on every device of the league", async () => {
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		const teams = deal([a[0]!, a[5]!], [(await dpidsOf(A))[0]!], [b[1]!], []);

		const read = async (userTid: number) => {
			g.setWithoutSavingToDB("userTid", userTid);
			return evaluateDeal(teams, new ValueChangeCalculator({ neutral: true }));
		};
		const fromA = await read(A);
		const fromB = await read(B);
		g.setWithoutSavingToDB("userTid", A);
		assert.deepStrictEqual(fromA, fromB);

		// Stock BBGM reads the deal differently from each GM's device.
		const stock = async (userTid: number) => {
			g.setWithoutSavingToDB("userTid", userTid);
			return evaluateDeal(teams, new ValueChangeCalculator());
		};
		const stockA = await stock(A);
		const stockB = await stock(B);
		g.setWithoutSavingToDB("userTid", A);
		assert.notDeepEqual(stockA, stockB);
	});
});

describe("one footing", () => {
	test("what one team gains the other gives up, whatever their strategies", async () => {
		const tA = await idb.cache.teams.get(A);
		const tB = await idb.cache.teams.get(B);
		const strategies = [tA!.strategy, tB!.strategy];
		tA!.strategy = "contending";
		tB!.strategy = "rebuilding";
		try {
			const a = await pidsOf(A);
			const b = await pidsOf(B);
			const teams = deal(
				[a[0]!, a[7]!],
				[(await dpidsOf(A))[0]!],
				[b[1]!, b[9]!],
				[(await dpidsOf(B))[1]!],
			);
			const dvs = await evaluateDeal(teams);
			assert.closeTo(dvs[0]! + dvs[1]!, 0, 1e-9);

			// Each team's own strategy would read it as two different deals.
			const own = await evaluateDeal(teams, new ValueChangeCalculator());
			assert.isAbove(Math.abs(own[0]! + own[1]!), 1e-3);
		} finally {
			tA!.strategy = strategies[0]!;
			tB!.strategy = strategies[1]!;
		}
	});
});

describe("evenDeal", () => {
	test("keeps the pieces checked and adds the other team's until even", async () => {
		const a = await pidsOf(A);
		const start = performance.now();
		const found = await evenDeal(deal([a[0]!], [], [], []));
		const ms = performance.now() - start;
		assert(found);
		const added = found.teams[1].pids.length + found.teams[1].dpids.length;
		console.log(
			`star for nothing: ${ms.toFixed(0)} ms, gets ${found.teams[1].pids.length}+${found.teams[1].dpids.length}, dvs ${found.dvs.map((x) => x.toFixed(2))}`,
		);
		assert.deepStrictEqual(found.teams[0].pids.slice(0, 1), [a[0]!]);
		assert(added > 0);
		assert((await dealEvenness(found.teams)).even);
		assert.deepStrictEqual(found.dvs, await evaluateDeal(found.teams));
	});

	test("either way round", async () => {
		const b = await pidsOf(B);
		const found = await evenDeal(deal([], [], [b[3]!], []));
		assert(found);
		assert(found.teams[1].pids.includes(b[3]!));
		assert(found.teams[0].pids.length + found.teams[0].dpids.length > 0);
		assert(found.even);
	});

	test("an even deal is left as it is", async () => {
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		for (const start of [
			deal([a[1]!], [], [], []),
			deal([a[4]!], [], [b[6]!], []),
		]) {
			const found = await evenDeal(start);
			assert(found);
			const again = await evenDeal(found.teams);
			assert(again);
			assert.deepStrictEqual(again.teams, found.teams);
		}
	});

	test("throws in nothing past even: no fewer pieces from the engine are even", async () => {
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		let checked = 0;
		for (const start of [
			deal([a[0]!], [], [], []),
			deal([a[2]!], [], [b[5]!], []),
			deal([], [], [b[1]!], []),
		]) {
			const found = await evenDeal(start);
			assert(found);
			const added =
				found.teams[0].pids.length +
				found.teams[0].dpids.length +
				found.teams[1].pids.length +
				found.teams[1].dpids.length -
				start[0].pids.length -
				start[1].pids.length;
			for (let max = 1; max < added; max++) {
				const fewer = await trade.makeItWork(helpers.deepCopy(start), {
					holdUserConstant: false,
					maxAssetsToAdd: max,
					valueChangeCalculator: new ValueChangeCalculator({ neutral: true }),
				});
				if (fewer) {
					checked += 1;
					assert.isFalse((await dealEvenness(fewer)).even);
				}
			}
		}
		assert(checked > 0);
	});

	test("a lopsided deal isn't even", async () => {
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		const lopsided = deal([a[0]!], [], [b.at(-1)!], []);
		assert.isFalse((await dealEvenness(lopsided)).even);
	});

	test("never adds a piece ruled out", async () => {
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		const excluded = b.slice(0, 8);
		const excludedPicks = (await dpidsOf(B)).slice(0, 2);
		const start = deal([a[0]!], [], [], []);
		start[1].pidsExcluded = excluded;
		start[1].dpidsExcluded = excludedPicks;
		const found = await evenDeal(start);
		if (found) {
			for (const pid of found.teams[1].pids) {
				assert(!excluded.includes(pid));
			}
			for (const dpid of found.teams[1].dpids) {
				assert(!excludedPicks.includes(dpid));
			}
		}

		// With nothing left to add, nothing makes it even.
		start[1].pidsExcluded = b;
		start[1].dpidsExcluded = await dpidsOf(B);
		assert.strictEqual(await evenDeal(start), undefined);
	});
});

describe("roster limits", () => {
	test("a full roster can't take on more players than it sends", async () => {
		g.setWithoutSavingToDB("maxRosterSize", 13);
		const a = await pidsOf(A);
		const b = await pidsOf(B);
		try {
			assert.match(
				(await rosterLimitIssue(deal([a[0]!], [], [b[0]!, b[1]!], []))) ?? "",
				/over the maximum roster size/,
			);
			assert.strictEqual(
				await rosterLimitIssue(deal([a[0]!, a[1]!], [], [b[0]!, b[1]!], [])),
				undefined,
			);
		} finally {
			g.setWithoutSavingToDB("maxRosterSize", 15);
		}
	});
});

describe("a trade with a human GM's team", () => {
	const putTrade = (teams: TradeTeams) =>
		idb.cache.trade.put({ rid: 0, teams });

	test("Make it fair for both teams makes it even", async () => {
		g.setWithoutSavingToDB("salaryCapType", "none");
		try {
			const a = await pidsOf(A);
			await putTrade(deal([a[0]!], [], [], []));
			const { changed, message } = await trade.makeItWorkTrade();
			assert.isTrue(changed);
			assert.strictEqual(message, "This would be fair for both teams.");
			const { teams } = await trade.get();
			assert(teams[0].pids.includes(a[0]!));
			assert((await dealEvenness(teams)).even);
		} finally {
			g.setWithoutSavingToDB("salaryCapType", "soft");
		}
	});

	test("a legal deal goes through once their GM accepted, however lopsided", async () => {
		g.setWithoutSavingToDB("salaryCapType", "none");
		try {
			const a = await pidsOf(A);
			const b = await pidsOf(B);
			await putTrade(deal([a.at(-1)!], [], [b[0]!], []));
			const result = await trade.propose(false);
			assert.isTrue(result.accepted);
			assert.strictEqual((await idb.cache.players.get(b[0]!))?.tid, A);
			assert.strictEqual((await idb.cache.players.get(a.at(-1)!))?.tid, B);
		} finally {
			g.setWithoutSavingToDB("salaryCapType", "soft");
		}
	});
});
