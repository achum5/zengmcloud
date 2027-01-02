import { afterEach, assert, beforeEach, describe, test } from "vitest";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g } from "../../util/index.ts";
import { env } from "../../util/env.ts";
import { PHASE } from "../../../common/constants.ts";
import {
	dealsWithTooFew,
	destinationOf,
	MAX_TRADE_TEAMS,
	tradeSides,
} from "../../../common/tradeSides.ts";
import type {
	DraftPick,
	TradeTeam,
	TradeTeams,
} from "../../../common/types.ts";
import { trade } from "../index.ts";
import { buildValuationLeague } from "../../../test/fixtures/valuationLeague.ts";
import { dealEvenness } from "./fairDeal.ts";
import { agreedTo, getOffers } from "./offers.ts";
import processTrade from "./processTrade.ts";
import { askCpu } from "./propose.ts";
import revertTrade from "./revertTrade.ts";

// The user's, and the two CPU teams it deals with
const A = 0;
const B = 1;
const C = 2;

const side = (
	tid: number,
	pids: Record<number, number>,
	dpids: Record<number, number> = {},
): TradeTeam => ({
	tid,
	pids: Object.keys(pids).map(Number),
	pidsExcluded: [],
	dpids: Object.keys(dpids).map(Number),
	dpidsExcluded: [],
	to: { pids, dpids },
});

// A team's men, best first
const pidsOf = async (tid: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", tid))
		.sort((a, b) => b.value - a.value)
		.map((p) => p.pid);

const tidOf = async (pid: number) => (await idb.cache.players.get(pid))!.tid;

const put = (teams: TradeTeams) => idb.cache.trade.put({ rid: 0, teams });

const pick = (dpid: number, tid: number): DraftPick => ({
	dpid,
	tid,
	originalTid: tid,
	round: 1,
	pick: 0,
	season: g.get("season") + 1,
});

// A's man to B, B's to C, C's and its pick to A
const round = async (nth = 3): Promise<TradeTeams> => {
	const [a, b, c] = await Promise.all([A, B, C].map(pidsOf));
	return [
		side(A, { [a![nth]!]: B }),
		side(B, { [b![nth]!]: C }),
		side(C, { [c![nth]!]: A }, { 102: A }),
	];
};

beforeEach(async () => {
	changeTracker.disable();
	changeTracker.reset();
	await buildValuationLeague({
		user: [{ ovr: 72 }, { ovr: 66 }, { ovr: 60 }],
		aiPicks: [1],
	});
	await idb.cache.draftPicks.add(pick(102, C));
	g.setWithoutSavingToDB("salaryCapType", "none");
	g.setWithoutSavingToDB("godMode", true);
});

afterEach(() => {
	env.onServer = false;
	g.setWithoutSavingToDB("salaryCapType", "soft");
});

describe("a trade of three teams", () => {
	test("sends every piece where it goes, and can be taken back", async () => {
		const teams = await round();
		const [a, b, c] = teams.map(({ pids }) => pids[0]!);
		const undo = await processTrade(teams, undefined);

		assert.deepEqual(
			[await tidOf(a!), await tidOf(b!), await tidOf(c!)],
			[B, C, A],
		);
		assert.strictEqual((await idb.cache.draftPicks.get(102))!.tid, A);

		const event = (await idb.cache.events.getAll()).at(-1) as any;
		assert.deepEqual(event.tids, [A, B, C]);
		assert.deepEqual(
			event.teams.map(({ assets }: any) =>
				assets.map(({ pid, dpid, fromTid }: any) => [pid ?? dpid, fromTid]),
			),
			[
				[
					[c, C],
					[102, C],
				],
				[[a, A]],
				[[b, B]],
			],
		);
		// Who had him before, on his own list too
		const { transactions } = (await idb.cache.players.get(b!))!;
		assert.deepInclude(transactions!.at(-1), {
			type: "trade",
			tid: C,
			fromTid: B,
			eid: event.eid,
		});

		assert.isDefined(undo);
		const error = await revertTrade(event.eid);
		assert.notTypeOf(error, "string");
		assert.deepEqual(
			[await tidOf(a!), await tidOf(b!), await tidOf(c!)],
			[A, B, C],
		);
		assert.strictEqual((await idb.cache.draftPicks.get(102))!.tid, C);
		assert.isUndefined(
			(await idb.cache.events.getAll()).find(({ eid }) => eid === event.eid),
		);
	});

	test("two teams are saved as they have always been", async () => {
		const [a] = await pidsOf(A);
		const [b] = await pidsOf(B);
		await processTrade(
			[
				{ ...side(A, { [a!]: B }), to: undefined },
				{ ...side(B, { [b!]: A }, { 100: A }), to: undefined },
			],
			undefined,
		);
		const event = (await idb.cache.events.getAll()).at(-1) as any;
		assert.deepEqual(
			event.teams.map(({ assets }: any) => assets.map(Object.keys)),
			[
				[
					["pid", "name", "contract", "ratingsIndex", "statsIndex"],
					["dpid", "season", "round", "originalTid"],
				],
				[["pid", "name", "contract", "ratingsIndex", "statsIndex"]],
			],
		);
	});

	test("the cap holds for the third team as for the others", async () => {
		g.setWithoutSavingToDB("salaryCapType", "soft");
		const teams = await round();
		const before = g.get("salaryCap");
		try {
			// Everybody over it, and only C takes back far more than it sends.
			g.setWithoutSavingToDB("salaryCap", 1);
			const even = await trade.summary(teams);
			assert.isUndefined(even.warning);

			const p = (await idb.cache.players.get(teams[1].pids[0]!))!;
			p.contracts = p.contracts.map((contract) => ({
				...contract,
				amounts: contract.amounts.map((amount) => amount * 3),
			}));
			await idb.cache.players.put(p);
			const s = await trade.summary(teams);
			assert.include(s.warning, `The ${s.teams[2]!.name} are over the salary`);
			assert.deepEqual(
				s.teams.map(({ gets }) => gets.total),
				[s.teams[2]!.total, s.teams[0].total, s.teams[1].total],
			);
		} finally {
			g.setWithoutSavingToDB("salaryCap", before);
		}
	});

	test("each team has to deal with two of the others", async () => {
		const [a, a2] = await pidsOf(A);
		const [b] = await pidsOf(B);
		const [c] = await pidsOf(C);
		const two: TradeTeams = [
			side(A, { [a!]: B, [a2!]: C }),
			side(B, { [b!]: A }),
			side(C, { [c!]: A }),
		];
		await put(two);
		const s = await trade.summary(two);
		assert.include(s.warning, s.teams[1].name);
		const { accepted } = await trade.propose(false);
		assert.isFalse(accepted);
		assert.strictEqual(await tidOf(a!), A);
	});

	// The heart of it: a CPU team has to want its side as if the person made all
	// of it, so nobody gets past one with the help of another.
	test("no CPU team takes what it wouldn't take from the person alone", async () => {
		const everybody = await Promise.all([A, B, C].map(pidsOf));
		let yes = 0;
		let no = 0;
		for (let i = 0; i < 60; i++) {
			// One or two each, always round, the person's the better ones: some
			// deals are good for the CPU teams and some aren't.
			const some = (k: number) =>
				[i, i * 3 + 1]
					.map((n) => everybody[k]![k * 2 + (n % (k === 0 ? 4 : 7))]!)
					.filter((pid, j, pids) => pids.indexOf(pid) === j)
					.slice(0, 1 + ((i + k) % 2));
			const to = (pids: number[], tid: number) =>
				Object.fromEntries(pids.map((pid) => [pid, tid]));
			const teams: TradeTeams = [
				side(A, to(some(0), B)),
				side(B, to(some(1), C), i % 3 === 0 ? { 100: A } : {}),
				side(C, to(some(2), A), i % 4 === 0 ? { 102: B } : {}),
			];

			const straight: string[] = [];
			for (const { tid, gives, gets } of tradeSides(teams).slice(1)) {
				// All it gets, the person's for a moment
				const lent: [number, number][] = [];
				for (const pid of gets.pids) {
					const p = (await idb.cache.players.get(pid))!;
					lent.push([pid, p.tid]);
					p.tid = A;
					await idb.cache.players.put(p);
				}
				const dp = gets.dpids[0] && (await idb.cache.draftPicks.get(102));
				if (dp) {
					dp.tid = A;
					await idb.cache.draftPicks.put(dp);
				}
				await put([
					{ ...side(A, {}), pids: gets.pids, dpids: gets.dpids, to: undefined },
					{
						...side(tid, {}),
						pids: gives.pids,
						dpids: gives.dpids,
						to: undefined,
					},
				]);
				const offer = await trade.propose(false);
				if (offer.accepted) {
					await offer.undo!();
				} else {
					straight.push(offer.message ?? "");
				}
				for (const [pid, tid] of lent) {
					const p = (await idb.cache.players.get(pid))!;
					p.tid = tid;
					await idb.cache.players.put(p);
				}
				if (dp) {
					const back = (await idb.cache.draftPicks.get(102))!;
					back.tid = C;
					await idb.cache.draftPicks.put(back);
				}
			}

			await put(teams);
			const all = await trade.propose(false);
			assert.strictEqual(all.accepted, straight.length === 0, `trade ${i}`);
			if (all.accepted) {
				yes += 1;
				await all.undo!();
			} else {
				no += 1;
			}
		}
		// (Both happen, or this says nothing.)
		assert.isAbove(yes, 3);
		assert.isAbove(no, 3);
	});
});

describe("what would make it work, with three teams", () => {
	const help = async (teams: TradeTeams) => {
		await put(teams);
		const { changed, message } = await trade.makeItWorkTrade();
		return { changed, message, teams: (await trade.get()).teams };
	};
	// All the user put in, and where it goes, is still so.
	const keeps = (before: TradeTeams, after: TradeTeams) => {
		for (const [i, t] of before.entries()) {
			for (const piece of ["pids", "dpids"] as const) {
				for (const id of t[piece]) {
					assert.include(after[i]![piece], id);
					assert.strictEqual(
						destinationOf(after, after[i]!, piece, id),
						destinationOf(before, t, piece, id),
					);
				}
			}
		}
	};

	beforeEach(async () => {
		for (const tid of [A, B, C]) {
			for (const round of [1, 2]) {
				await idb.cache.draftPicks.add({
					...pick(200 + tid * 10 + round, tid),
					round,
				});
			}
		}
	});

	test("every CPU team then takes it, and it is a trade the rules allow", async () => {
		const [a, b, c] = await Promise.all([A, B, C].map(pidsOf));
		const starts: TradeTeams[] = [
			// One man asked for, and a team that isn't in it yet
			[side(A, {}), side(B, { [b![4]!]: A }), side(C, {})],
			// The user's best to one of them, for one of the other's
			[side(A, { [a![0]!]: B }), side(B, {}), side(C, { [c![3]!]: A })],
			// Round
			[
				side(A, { [a![2]!]: B }),
				side(B, { [b![3]!]: C }),
				side(C, { [c![4]!]: A }),
			],
		];
		let worked = 0;
		for (const start of starts) {
			const before = structuredClone(start);
			const { changed, message, teams } = await help(start);
			keeps(before, teams);
			if (!message.includes("How does this sound?")) {
				continue;
			}
			worked += 1;
			assert.isTrue(changed);
			assert.isUndefined(dealsWithTooFew(teams));
			const offer = await trade.propose(false);
			assert.isTrue(offer.accepted, offer.message ?? "");
			await offer.undo!();
		}
		assert.isAbove(worked, 1);
	});

	test("what one team puts in can go to another that still wants something", async () => {
		// The user has nothing to add: all C gets is what B gives for A's best.
		const [a, , c] = await Promise.all([A, B, C].map(pidsOf));
		const start: TradeTeams = [
			side(A, { [a![0]!]: B }),
			side(B, {}),
			side(C, { [c![6]!]: A }),
		];
		start[0].pidsExcluded = a!.slice(1);
		start[0].dpidsExcluded = (
			await idb.cache.draftPicks.indexGetAll("draftPicksByTid", A)
		).map(({ dpid }) => dpid);
		const { message, teams } = await help(start);
		assert.include(message, "How does this sound?");
		assert.deepEqual(teams[0].pids, [a![0]!]);
		assert.lengthOf(teams[0].dpids, 0);
		const toC = tradeSides(teams)[2]!.gets;
		assert.isAbove(toC.pids.length + toC.dpids.length, 0);
		assert.isTrue((await trade.propose(false)).accepted);
	});

	test("says which team nothing would do it for, and changes nothing", async () => {
		const [a, , c] = await Promise.all([A, B, C].map(pidsOf));
		const start: TradeTeams = [
			side(A, { [a![1]!]: B }),
			side(B, {}),
			side(C, { [c![0]!]: A }),
		];
		for (const t of start) {
			const all = await pidsOf(t.tid);
			t.pidsExcluded = all.filter((pid) => !t.pids.includes(pid));
			t.dpidsExcluded = (
				await idb.cache.draftPicks.indexGetAll("draftPicksByTid", t.tid)
			).map(({ dpid }) => dpid);
		}
		const before = structuredClone(start);
		const { changed, message, teams } = await help(start);
		assert.isFalse(changed);
		assert.include(
			message,
			`${g.get("teamInfoCache")[C]!.region} GM: "I can't afford`,
		);
		assert.deepEqual(teams, before);
	});

	test("between league mates, it is made fair for every one of them", async () => {
		g.setWithoutSavingToDB("userTids", [A, B, C]);
		const [a, b] = await Promise.all([A, B].map(pidsOf));
		const start: TradeTeams = [
			side(A, { [a![1]!]: C }),
			side(B, { [b![5]!]: A }),
			side(C, {}),
		];
		const before = structuredClone(start);
		assert.isFalse((await dealEvenness(start)).even);
		const { message, teams } = await help(start);
		assert.match(message, /^This would be fair for every team\./);
		keeps(before, teams);
		assert.deepEqual((await dealEvenness(teams)).evenFor, [true, true, true]);
		assert.isUndefined(dealsWithTooFew(teams));

		const again = await help(teams);
		assert.isFalse(again.changed);
		assert.include(again.message, "already fair for every team");
	});

	test("with a CPU team and a league mate's, both are seen to", async () => {
		g.setWithoutSavingToDB("userTids", [A, B]);
		const teams0 = await round(2);
		teams0[2]!.dpids = [];
		const { message, teams } = await help(teams0);
		assert.include(
			message,
			`${g.get("teamInfoCache")[C]!.region} GM: "How does this sound?"`,
		);
		assert.isTrue((await dealEvenness(teams)).evenFor[1]);
		const sides = tradeSides(teams);
		assert.isTrue((await askCpu(sides[2]!, sides.slice(0, 2))).ok);
	});
});

describe("between league mates", () => {
	const propose = async (tid: number, teams: TradeTeams) => {
		g.setWithoutSavingToDB("userTid", tid);
		const at = teams.findIndex((t) => t.tid === tid);
		const [us] = teams.splice(at, 1);
		teams.unshift(us!);
		await put(teams);
		return trade.propose(false);
	};

	test("it goes through once every one of them has agreed", async () => {
		g.setWithoutSavingToDB("userTids", [A, B, C]);
		g.setWithoutSavingToDB("tradeOffers", []);
		env.onServer = true;
		const teams = await round();
		const pid = teams[0].pids[0]!;

		const first = await propose(A, structuredClone(teams));
		assert.isFalse(first.accepted);
		const name = (tid: number) => {
			const { region, name } = g.get("teamInfoCache")[tid]!;
			return `${region} ${name}`;
		};
		assert.strictEqual(
			first.message,
			`Offer sent to the ${name(B)} and ${name(C)}.`,
		);

		const second = await propose(B, structuredClone(teams));
		assert.isFalse(second.accepted);
		assert.strictEqual(second.message, `Offer sent to the ${name(C)}.`);
		// The same offer, which B is in on now
		const offers = await getOffers();
		assert.lengthOf(offers, 1);
		assert.deepEqual(agreedTo(offers[0]!), [A, B]);
		assert.strictEqual(await tidOf(pid), A);

		const third = await propose(C, structuredClone(teams));
		assert.isTrue(third.accepted);
		assert.strictEqual(await tidOf(pid), B);
	});

	test("a CPU team in it still has to want its side", async () => {
		g.setWithoutSavingToDB("userTids", [A, B]);
		g.setWithoutSavingToDB("tradeOffers", []);
		env.onServer = true;
		const [a, b, c] = await Promise.all([A, B, C].map(pidsOf));
		// C's best man for B's worst
		const offer = await propose(A, [
			side(A, { [a![1]!]: B }),
			side(B, { [b!.at(-1)!]: C }),
			side(C, { [c![0]!]: A }),
		]);
		assert.isFalse(offer.accepted);
		assert.include(
			offer.message,
			`Trade rejected! ${g.get("teamInfoCache")[C]!.region} GM: "`,
		);
		assert.lengthOf(await getOffers(), 0);
	});
});

test("trades are only open when they are for two teams", async () => {
	g.setWithoutSavingToDB("phase", PHASE.AFTER_TRADE_DEADLINE);
	g.setWithoutSavingToDB("tradesAfterDeadline", false);
	await put(await round());
	const offer = await trade.propose(false);
	assert.isFalse(offer.accepted);
	assert.include(offer.message, "after the trade deadline");
	assert.isAtLeast(MAX_TRADE_TEAMS, 3);
});
