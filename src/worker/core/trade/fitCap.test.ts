import { assert, beforeEach, describe, test } from "vitest";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g } from "../../util/index.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { dealsWithTooFew, tradeSides } from "../../../common/tradeSides.ts";
import type { TradeTeam, TradeTeams } from "../../../common/types.ts";
import { range } from "../../../common/utils.ts";
import { createContract } from "../contract/index.ts";
import { trade } from "../index.ts";
import {
	buildValuationLeague,
	NUM_TEAMS,
	USER_TID,
} from "../../../test/fixtures/valuationLeague.ts";
import { askCpu } from "./propose.ts";
import { dealEvenness } from "./fairDeal.ts";

const NOTHING = { pids: [], dpids: [] };

// A league where about half the teams are over the cap, with contracts all over
// the place, and a pick for each
const buildLeague = async (seed: number) => {
	const rand = makeSeededRandom(seed);
	await buildValuationLeague({
		user: [{ ovr: 66 }, { ovr: 60 }],
		aiPicks: [1],
	});
	const season = g.get("season");
	const payrolls = range(NUM_TEAMS).map(() => 0);
	for (const p of await idb.cache.players.getAll()) {
		if (p.tid < 0) {
			continue;
		}
		const amount = Math.round(1000 + 25_000 * rand() ** 2);
		payrolls[p.tid]! += amount;
		p.contracts = [
			createContract({
				contract: { amount, exp: season + 2 },
				type: "unknown",
			}),
		];
		await idb.cache.players.put(p);
	}
	for (const tid of range(NUM_TEAMS)) {
		await idb.cache.draftPicks.add({
			dpid: 200 + tid,
			tid,
			originalTid: tid,
			round: 1,
			pick: 0,
			season: season + 1,
		});
	}
	g.setWithoutSavingToDB(
		"salaryCap",
		payrolls.toSorted((a, b) => a - b)[2]! - 1000,
	);
	return rand;
};

const side = (tid: number, pids: number[]): TradeTeam => ({
	tid,
	pids,
	pidsExcluded: [],
	dpids: [],
	dpidsExcluded: [],
});

const pidsOf = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid))
		.sort((a, b) => b.value - a.value)
		.map((p) => p.pid);

// Trades the cap doesn't allow, a man of each team's for the next one's
const overCap = async (rand: () => number, numTeams: number, n: number) => {
	const found: TradeTeams[] = [];
	for (let tries = 0; tries < 200 && found.length < n; tries++) {
		const others = range(1, NUM_TEAMS).sort(() => rand() - 0.5);
		const tids = [USER_TID, ...others.slice(0, numTeams - 1)];
		const teams = [];
		for (const tid of tids) {
			const pids = await pidsOf(tid);
			teams.push(side(tid, [pids[Math.floor(rand() * 8)]!]));
		}
		if (numTeams > 2) {
			for (const [i, t] of teams.entries()) {
				const to = { [t.pids[0]!]: tids[(i + 1) % numTeams]! };
				t.to = { pids: to, dpids: {} };
			}
		}
		const deal = teams as unknown as TradeTeams;
		if ((await trade.summary(deal)).warningAmount !== undefined) {
			found.push(deal);
		}
	}
	assert.lengthOf(found, n);
	return found;
};

const all = (teams: TradeTeams, piece: "pids" | "dpids") =>
	teams.flatMap((t) => t[piece]);

const cpuTeamsTake = async (teams: TradeTeams) => {
	const sides = tradeSides(teams);
	for (const one of sides.slice(1)) {
		const others = sides.filter((other) => other !== one);
		if (!(await askCpu(one, others)).ok) {
			return false;
		}
	}
	return true;
};

beforeEach(() => {
	changeTracker.disable();
	changeTracker.reset();
	g.setWithoutSavingToDB("salaryCapType", "soft");
	g.setWithoutSavingToDB("userTids", [USER_TID]);
});

describe("a trade made to fit the salary cap", () => {
	for (const [name, capType, numTeams] of [
		["of two teams", "soft", 2],
		["of two teams, under a hard cap", "hard", 2],
		["of three teams", "soft", 3],
	] as const) {
		test(`${name}: all that was in it is, the cap allows it, and every CPU team takes it`, async () => {
			let fit = 0;
			let asked = 0;
			for (const seed of range(3)) {
				const rand = await buildLeague(seed);
				g.setWithoutSavingToDB("salaryCapType", capType);
				for (const teams of await overCap(rand, numTeams, 4)) {
					asked += 1;
					await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
					const { changed, teams: now } = await trade.fitCapTrade(NOTHING);
					assert.deepEqual((await trade.get()).teams, now ?? teams);
					if (!now) {
						continue;
					}
					assert.isTrue(changed);
					fit += 1;
					for (const [i, t] of teams.entries()) {
						assert.includeMembers(now[i]!.pids, t.pids);
					}
					assert.isUndefined((await trade.summary(now)).warning);
					assert.isUndefined(dealsWithTooFew(now));
					assert.isTrue(await cpuTeamsTake(now));
					// (It's fine as it is now.)
					assert.isFalse((await trade.fitCapTrade(NOTHING)).changed);
				}
			}
			assert.isAtLeast(fit, asked / 3);
		});
	}

	test("what is ruled out stays out however often it's asked, and what came with it isn't kept", async () => {
		const rand = await buildLeague(1);
		let again = 0;
		for (const teams of await overCap(rand, 2, 5)) {
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			const put = { pids: [] as number[], dpids: [] as number[] };
			const ruledOut: number[] = [];
			for (let click = 0; click < 5; click++) {
				const { teams: now } = await trade.fitCapTrade(put);
				if (!now) {
					break;
				}
				for (const piece of ["pids", "dpids"] as const) {
					const before = all(teams, piece);
					put[piece].push(
						...all(now, piece).filter((x) => !before.includes(x)),
					);
				}
				assert.isEmpty(all(now, "pids").filter((x) => ruledOut.includes(x)));
				// (Not a pile of what each click put in)
				assert.isAtMost(all(now, "pids").length + all(now, "dpids").length, 8);
				assert.isUndefined((await trade.summary(now)).warning);

				const t = now.find((t) => t.pids.some((x) => put.pids.includes(x)));
				if (!t) {
					break;
				}
				const out = t.pids.find((x) => put.pids.includes(x))!;
				ruledOut.push(out);
				t.pids = t.pids.filter((x) => x !== out);
				t.pidsExcluded.push(out);
				await trade.updatePlayers(now);
				again += 1;
			}
		}
		assert.isAbove(again, 4);
	});

	test("an untouchable player isn't put in", async () => {
		const rand = await buildLeague(2);
		for (const p of await idb.cache.players.indexGetAll(
			"playersByTid",
			USER_TID,
		)) {
			p.untouchableTid = USER_TID;
			await idb.cache.players.put(p);
		}
		for (const teams of await overCap(rand, 2, 4)) {
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			for (const help of [
				() => trade.fitCapTrade(NOTHING),
				() => trade.makeItWorkTrade(),
			]) {
				await help();
				assert.deepEqual((await trade.get()).teams[0].pids, teams[0].pids);
			}
		}
	});

	test("between two people, it stays as even as it was", async () => {
		const rand = await buildLeague(3);
		g.setWithoutSavingToDB("userTids", range(NUM_TEAMS));
		let fit = 0;
		for (const teams of await overCap(rand, 2, 6)) {
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			const before = await dealEvenness(teams);
			const { teams: now } = await trade.fitCapTrade(NOTHING);
			if (now) {
				fit += 1;
				const after = await dealEvenness(now);
				assert.isTrue(
					after.even ||
						Math.abs(after.leans[0]!) <= Math.abs(before.leans[0]!) + 0.05,
				);
				assert.isUndefined((await trade.summary(now)).warning);
			}
		}
		assert.isAbove(fit, 2);
	});
});
