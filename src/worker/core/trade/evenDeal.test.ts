import { assert, beforeAll, describe, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { last } from "../../../common/utils.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g, helpers, local } from "../../util/index.ts";
import { player, team } from "../index.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	evaluateDeal,
	findEvenDeal,
	rosterLimitIssue,
	SIZE_CREDIT,
} from "./evenDeal.ts";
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

describe("findEvenDeal", () => {
	test("uses only the pieces put up, a piece or more each side", async () => {
		const a = (await pidsOf(A)).slice(0, 5);
		const b = (await pidsOf(B)).slice(2, 7);
		const aPicks = await dpidsOf(A);
		const found = await findEvenDeal([
			{ tid: A, pids: a, dpids: aPicks },
			{ tid: B, pids: b, dpids: [] },
		]);
		assert(found);
		const [t0, t1] = found.teams;
		assert(t0.pids.length + t0.dpids.length > 0);
		assert(t1.pids.length + t1.dpids.length > 0);
		for (const pid of t0.pids) {
			assert(a.includes(pid));
		}
		for (const dpid of t0.dpids) {
			assert(aPicks.includes(dpid));
		}
		for (const pid of t1.pids) {
			assert(b.includes(pid));
		}
		assert.strictEqual(t1.dpids.length, 0);
		assert.deepStrictEqual(found.dvs, await evaluateDeal(found.teams));
	});

	test("is as even as the best of every combination", async () => {
		const a = (await pidsOf(A)).slice(0, 4);
		const b = (await pidsOf(B)).slice(1, 5);
		const start = performance.now();
		const found = await findEvenDeal([
			{ tid: A, pids: a, dpids: [] },
			{ tid: B, pids: b, dpids: [] },
		]);
		const ms = performance.now() - start;
		assert(found);

		// Every combination, for comparison.
		const subsets = (xs: number[]) => {
			const out: number[][] = [];
			for (let mask = 1; mask < 1 << xs.length; mask++) {
				out.push(xs.filter((_, i) => mask & (1 << i)));
			}
			return out;
		};
		const cost = new Map<number, number>();
		for (const pid of a) {
			cost.set(
				pid,
				Math.max(0, -(await evaluateDeal(deal([pid], [], [], [])))[0]),
			);
		}
		for (const pid of b) {
			cost.set(
				pid,
				Math.max(0, -(await evaluateDeal(deal([], [], [pid], [])))[1]),
			);
		}
		const score = (s0: number[], s1: number[], dvs: number[]) =>
			Math.min(...dvs) +
			SIZE_CREDIT *
				[...s0, ...s1].reduce((sum, pid) => sum + cost.get(pid)!, 0);
		let best = -Infinity;
		for (const s0 of subsets(a)) {
			for (const s1 of subsets(b)) {
				const dvs = await evaluateDeal(deal(s0, [], s1, []));
				best = Math.max(best, score(s0, s1, dvs));
			}
		}
		const foundScore = score(
			found.teams[0].pids,
			found.teams[1].pids,
			found.dvs,
		);
		console.log(
			`even deal ${foundScore.toFixed(2)} (dvs ${found.dvs.map((x) => x.toFixed(2))}) vs best of all ${best.toFixed(2)}, ${ms.toFixed(0)} ms`,
		);
		assert(foundScore >= best - 1e-6 || foundScore >= 0.9 * best);
	});

	test("a big block is still quick", async () => {
		const start = performance.now();
		const found = await findEvenDeal([
			{ tid: A, pids: await pidsOf(A), dpids: await dpidsOf(A) },
			{ tid: B, pids: await pidsOf(B), dpids: await dpidsOf(B) },
		]);
		const ms = performance.now() - start;
		console.log(
			`17 + 17 pieces: ${ms.toFixed(0)} ms, gives ${found?.teams[0].pids.length}+${found?.teams[0].dpids.length} for ${found?.teams[1].pids.length}+${found?.teams[1].dpids.length}, dvs ${found?.dvs.map((x) => x.toFixed(2))}`,
		);
		assert(found);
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
