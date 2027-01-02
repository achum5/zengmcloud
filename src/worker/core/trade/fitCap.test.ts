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

const NO_PIECES = { pids: [] as number[], dpids: [] as number[] };
const NOTHING = { tids: [], ...NO_PIECES };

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
	g.setWithoutSavingToDB("maxRosterSize", 15);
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
			const put = {
				tids: [] as number[],
				pids: [] as number[],
				dpids: [] as number[],
			};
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

	describe("with a third team, where two can't", () => {
		// The user's roster is full, and not many of it may go
		const fewToGive = async (seed: number, n: number) => {
			const rand = await buildLeague(seed);
			const found = await overCap(rand, 2, n);
			for (const [user] of found) {
				user.pidsExcluded = (await pidsOf(USER_TID)).filter(
					(pid) => !user.pids.includes(pid) && rand() < 0.8,
				);
				user.dpidsExcluded = [200 + USER_TID];
			}
			g.setWithoutSavingToDB("maxRosterSize", (await pidsOf(USER_TID)).length);
			return found;
		};
		const start = async (teams: TradeTeams) => {
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			return { tids: [] as number[], ...structuredClone(NO_PIECES) };
		};
		const fit = async (put: Awaited<ReturnType<typeof start>>) => {
			const before = (await trade.get()).teams;
			const { message, teams: now } = await trade.fitCapTrade(put);
			if (now) {
				for (const piece of ["pids", "dpids"] as const) {
					const had = all(before, piece);
					put[piece].push(...all(now, piece).filter((x) => !had.includes(x)));
				}
				put.tids.push(
					...now
						.map(({ tid }) => tid)
						.filter((tid) => !before.some((t) => t.tid === tid)),
				);
			}
			return { message, now };
		};
		const thirdOf = (teams: TradeTeams | undefined) => teams?.[2];

		test("it is one every team takes, with every piece of the user's still in it and nothing ruled out", async () => {
			let found = 0;
			for (const seed of range(4)) {
				for (const teams of await fewToGive(seed, 8)) {
					const { message, now } = await fit(await start(teams));
					const third = thirdOf(now);
					if (!now || !third) {
						continue;
					}
					found += 1;
					assert.lengthOf(now, 3);
					for (const [i, t] of teams.entries()) {
						assert.strictEqual(now[i]!.tid, t.tid);
						assert.includeMembers(now[i]!.pids, t.pids);
						for (const pid of t.pids) {
							assert.strictEqual(now[i]!.to!.pids[pid], teams[1 - i]!.tid);
						}
					}
					for (const t of now) {
						assert.isEmpty(t.pids.filter((x) => t.pidsExcluded.includes(x)));
					}
					assert.isUndefined((await trade.summary(now)).warning);
					assert.isUndefined(dealsWithTooFew(now));
					assert.isTrue(await cpuTeamsTake(now));
					assert.include(message, g.get("teamInfoCache")[third.tid]!.name);
				}
			}
			assert.isAbove(found, 2);
		});

		test("one turned down isn't brought back, and nor is a player of one that left", async () => {
			let again = 0;
			let ruledOut = 0;
			for (const seed of range(4)) {
				for (const teams of await fewToGive(seed, 8)) {
					const put = await start(teams);
					const out = new Set<number>();
					const outPids = new Set<number>();
					for (let click = 0; click < 6; click++) {
						const { now } = await fit(put);
						const third = thirdOf(now);
						if (!now || !third) {
							break;
						}
						assert.isFalse(out.has(third.tid));
						assert.isEmpty(third.pids.filter((pid) => outPids.has(pid)));
						again += click > 0 ? 1 : 0;
						if (click % 2 === 0 && third.pids.length > 0) {
							// X on a player of its
							const pid = third.pids[0]!;
							outPids.add(pid);
							ruledOut += 1;
							third.pids = third.pids.filter((x) => x !== pid);
							third.pidsExcluded.push(pid);
							await trade.updatePlayers(now);
						} else {
							out.add(third.tid);
							await trade.changeTeams(
								teams.map((t, i) => ({
									...t,
									pidsExcluded: now[i]!.pidsExcluded,
								})) as unknown as TradeTeams,
								[third.tid],
							);
						}
					}
				}
			}
			assert.isAbove(again, 4);
			assert.isAbove(ruledOut, 2);
		});

		test("only a CPU team is brought in", async () => {
			let found = 0;
			for (const seed of range(3)) {
				g.setWithoutSavingToDB("userTids", [USER_TID]);
				for (const teams of await fewToGive(seed, 8)) {
					g.setWithoutSavingToDB("userTids", [USER_TID]);
					found += thirdOf((await fit(await start(teams))).now) ? 1 : 0;
					g.setWithoutSavingToDB(
						"userTids",
						range(NUM_TEAMS).filter((tid) => tid !== teams[1].tid),
					);
					assert.isUndefined(thirdOf((await fit(await start(teams))).now));
				}
			}
			assert.isAbove(found, 0);
		});
	});

	test("one the cap allows and the CPU team turns down is made to work too", async () => {
		const rand = await buildLeague(4);
		let worked = 0;
		for (const tid of range(1, NUM_TEAMS)) {
			const ours = await pidsOf(USER_TID);
			const theirs = await pidsOf(tid);
			const teams: TradeTeams = [
				side(USER_TID, [ours[3 + Math.floor(rand() * 3)]!]),
				side(tid, [theirs[Math.floor(rand() * 3)]!]),
			];
			if ((await trade.summary(teams)).warning || (await cpuTeamsTake(teams))) {
				continue;
			}
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			const { teams: now } = await trade.fitCapTrade(NOTHING);
			if (now) {
				worked += 1;
				assert.includeMembers(now[1].pids, teams[1].pids);
				assert.isUndefined((await trade.summary(now)).warning);
				assert.isTrue(await cpuTeamsTake(now));
			}
		}
		assert.isAbove(worked, 0);
	});

	test("between two people, it is fair for both, or else as even as it was", async () => {
		const rand = await buildLeague(3);
		g.setWithoutSavingToDB("userTids", range(NUM_TEAMS));
		let fit = 0;
		let even = 0;
		for (const teams of await overCap(rand, 2, 6)) {
			await idb.cache.trade.put({ rid: 0, teams: structuredClone(teams) });
			const before = await dealEvenness(teams);
			const { teams: now } = await trade.fitCapTrade(NOTHING);
			if (now) {
				fit += 1;
				const after = await dealEvenness(now);
				even += after.even ? 1 : 0;
				assert.isTrue(
					after.even ||
						Math.abs(after.leans[0]!) <= Math.abs(before.leans[0]!) + 0.05,
				);
				assert.isUndefined((await trade.summary(now)).warning);
			}
		}
		assert.isAbove(fit, 2);
		assert.isAbove(even, fit / 2);
	});
});
