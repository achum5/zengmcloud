import { assert, beforeEach, describe, test } from "vitest";
import { idb } from "../../db/index.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { g } from "../../util/index.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { dealsWithTooFew, tradeSides } from "../../../common/tradeSides.ts";
import { range } from "../../../common/utils.ts";
import { createContract } from "../contract/index.ts";
import { ValueChangeCalculator } from "../team/ValueChangeCalculator.ts";
import {
	buildValuationLeague,
	NUM_TEAMS,
	USER_TID,
} from "../../../test/fixtures/valuationLeague.ts";
import makeItWork from "./makeItWork.ts";
import { askCpu } from "./propose.ts";
import summary from "./summary.ts";
import { thirdTeamSearch } from "./thirdTeam.ts";

const tids = range(NUM_TEAMS).filter((tid) => tid !== USER_TID);

// A league where about half the teams are over the cap, with contracts all over
// the place, and a pick for each
const buildLeague = async (seed: number) => {
	const rand = makeSeededRandom(seed);
	const { userExtra } = await buildValuationLeague({
		user: [{ ovr: 72 }, { ovr: 66 }],
		aiPicks: [1],
	});
	const season = g.get("season");
	const payrolls = range(NUM_TEAMS).map(() => 0);
	for (const p of await idb.cache.players.getAll()) {
		if (p.tid < 0) {
			continue;
		}
		const amount = Math.round(
			1000 + 40_000 * rand() * Math.max(0, (p.value - 40) / 32),
		);
		payrolls[p.tid]! += amount;
		p.contracts = [
			createContract({
				contract: { amount, exp: season + 2 },
				type: "unknown",
			}),
		];
		await idb.cache.players.put(p);
	}
	for (const tid of range(2, NUM_TEAMS)) {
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
		payrolls.toSorted((a, b) => a - b)[NUM_TEAMS / 2]!,
	);
	return userExtra[0].pid as number;
};

const offersFor = async (pid: number) => {
	const valuer = new ValueChangeCalculator();
	const offers = [];
	for (const tid of tids) {
		const offer = await makeItWork(
			[
				{
					tid: USER_TID,
					pids: [pid],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
				{
					tid,
					pids: [],
					pidsExcluded: [],
					dpids: [],
					dpidsExcluded: [],
				},
			],
			{
				holdUserConstant: true,
				maxAssetsToAdd: 5,
				valueChangeCalculator: valuer,
			},
		);
		if (offer) {
			offers.push(offer);
		}
	}
	return {
		offers,
		withThird: await (
			await thirdTeamSearch({ tids, valuer })
		)({ buyers: tids, offered: { pids: [pid], dpids: [] }, offers }),
	};
};

beforeEach(() => {
	changeTracker.disable();
	changeTracker.reset();
	g.setWithoutSavingToDB("salaryCapType", "soft");
});

describe("offers with a third team in them", () => {
	test("keep to the cap, suit every CPU team, and beat what two teams can do", async () => {
		const neutral = new ValueChangeCalculator({ neutral: true });
		let found = 0;
		for (const seed of range(8)) {
			const pid = await buildLeague(seed);
			const { offers, withThird } = await offersFor(pid);
			found += withThird.length;

			const worth = async (teams: (typeof offers)[number]) => {
				const { gives, gets } = tradeSides(teams)[0]!;
				return neutral.evaluate({
					tid: USER_TID,
					pidsAdd: gets.pids,
					pidsRemove: gives.pids,
					dpidsAdd: gets.dpids,
					dpidsRemove: gives.dpids,
					tradingPartnerTid: teams[1].tid,
				});
			};
			let best = -Infinity;
			for (const offer of offers) {
				if (!(await summary(offer)).warning) {
					best = Math.max(best, await worth(offer));
				}
			}

			for (const teams of withThird) {
				assert.lengthOf(teams, 3);
				assert.strictEqual(teams[0].tid, USER_TID);
				assert.deepEqual(teams[0].pids, [pid]);
				assert.isUndefined(dealsWithTooFew(teams));
				assert.isUndefined((await summary(teams)).warning);
				assert.isAbove(await worth(teams), best);

				const sides = tradeSides(teams);
				for (const side of sides.slice(1)) {
					const others = sides.filter((other) => other !== side);
					assert.isTrue((await askCpu(side, others)).ok);
				}
			}
			// Each another one
			const buyers = withThird.map((teams) => teams[1].tid);
			assert.lengthOf(new Set(buyers), buyers.length);
		}
		assert.isAbove(found, 0);
	});

	test("only from the teams asked, for something", async () => {
		// (The first of the leagues above with any in it)
		let pid = -1;
		let all: Awaited<ReturnType<typeof offersFor>>["withThird"] = [];
		for (let seed = 0; all.length === 0; seed++) {
			pid = await buildLeague(seed);
			all = (await offersFor(pid)).withThird;
		}
		const buyer = all[0]![1].tid;
		const withThirdTeam = await thirdTeamSearch({
			tids,
			valuer: new ValueChangeCalculator(),
		});
		const own = await withThirdTeam({
			buyers: [buyer],
			offered: { pids: [pid], dpids: [] },
			offers: [],
		});
		assert.deepEqual(
			own.map((teams) => teams[1].tid),
			[buyer],
		);
		assert.isEmpty(
			await withThirdTeam({
				buyers: tids,
				offered: { pids: [], dpids: [] },
				offers: [],
			}),
		);
	});
});
