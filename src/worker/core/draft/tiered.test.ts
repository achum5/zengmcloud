import { afterAll, assert, beforeAll, describe, test } from "vitest";
import {
	getDryYears,
	getTieredChances,
	initializeTiered,
	projectTieredFinalFour,
} from "./tiered.ts";
import { getDraftLotteryProbs } from "./draftLottery.ts";
import { getSlotPickProbs } from "./getSlotPickProbs.ts";
import { loadTeamSeasons } from "./testHelpers.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { draft } from "../index.ts";
import { PHASE } from "../../../common/constants.ts";
import type {
	DraftLotteryResult,
	Phase,
	PlayoffSeriesTeam,
} from "../../../common/types.ts";

// Dominic's sheet (nba_lottery_odds_26_teams.xlsx): odds of the team in each
// lottery slot (worst record first) landing each pick, 7 drawn, 26 teams
const SHEET_ODDS = [
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.5519105687, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.2614787376, 0.2904318311, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.1157648674, 0.2914277404, 0.1447179609, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.04704196038, 0.2061687211, 0.2309728894,
		0.06772699775, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.01706839352, 0.1198942674, 0.2324960411,
		0.1529664919, 0.02948537479, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.005278716556, 0.0589483848, 0.181838899,
		0.2056545027, 0.08838086347, 0.01180920209, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0,
	],
	[
		0.06802721088, 0.0668308837, 0.0655585984, 0.0642020391, 0.06275161283,
		0.0611962048, 0.05952288161, 0.001270234635, 0.02405089152, 0.1167179256,
		0.2080538972, 0.1524413312, 0.04508050367, 0.004295784813, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0.0001865212371, 0.008052810013,
		0.06863573951, 0.1986428146, 0.2359318792, 0.1219516334, 0.02628928557,
		0.001861921799, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0.001025353671, 0.0211380089, 0.1134653566,
		0.2301586399, 0.2021454776, 0.07959404413, 0.01329033166, 0.0007353928354,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0, 0.003482535614, 0.04419558821,
		0.1628726428, 0.2397314047, 0.157622656, 0.04730701266, 0.006080689598,
		0.0002600757072, 0, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0, 0, 0.009294350993, 0.07941341687,
		0.2083926249, 0.2255185665, 0.1111132482, 0.02526602833, 0.002473714175,
		8.065528268e-5, 0, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0, 0, 0, 0.0213158518, 0.1269353578,
		0.2398600078, 0.1907231582, 0.0699112432, 0.01190984255, 0.0008757383928,
		2.140555577e-5, 0, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0, 0, 0, 0, 0.04395379563, 0.1831269082,
		0.2476683728, 0.1431603795, 0.03853081771, 0.004844546801, 0.0002630574977,
		4.727273914e-6, 0, 0, 0, 0, 0, 0,
	],
	[
		0.04761904762, 0.0478765091, 0.0481291579, 0.04837406059, 0.04860736787,
		0.04882400561, 0.04901724598, 0, 0, 0, 0, 0, 0, 0.08369274707, 0.238313012,
		0.2262398996, 0.09342824707, 0.01815671271, 0.00165600285, 6.514282415e-5,
		8.412194882e-7, 0, 0, 0, 0, 0,
	],
	[
		0.02721088435, 0.0279574058, 0.02875866862, 0.02962117395, 0.03055246935,
		0.03156134948, 0.03265809406, 0, 0, 0, 0, 0, 0, 0, 0.1497229427,
		0.3234269272, 0.2336594529, 0.07333633773, 0.01077637511, 0.0007363331172,
		2.138633146e-5, 1.993995394e-7, 0, 0, 0, 0,
	],
	[
		0.02721088435, 0.0279574058, 0.02875866862, 0.02962117395, 0.03055246935,
		0.03156134948, 0.03265809406, 0, 0, 0, 0, 0, 0, 0, 0, 0.2051794398,
		0.3434818204, 0.1915273197, 0.0460832154, 0.005139874267, 0.0002626681479,
		5.579858096e-6, 3.674032271e-8, 0, 0, 0,
	],
	[
		0.02721088435, 0.0279574058, 0.02875866862, 0.02962117395, 0.03055246935,
		0.03156134948, 0.03265809406, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.2762560295,
		0.3449323549, 0.1429229034, 0.02541756383, 0.002073866963, 7.610646052e-5,
		1.12452796e-6, 4.868796397e-9, 0, 0,
	],
	[
		0.02721088435, 0.0279574058, 0.02875866862, 0.02962117395, 0.03055246935,
		0.03156134948, 0.03265809406, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.3662463345,
		0.319328879, 0.09361736789, 0.01179574062, 0.0006745725585, 1.689772389e-5,
		1.617542253e-7, 4.077144471e-10, 0,
	],
	[
		0.01360544218, 0.01417161344, 0.01479073498, 0.01547065803, 0.01622085529,
		0.0170528561, 0.01798082653, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.4789481612,
		0.3295365237, 0.07481699196, 0.007105871303, 0.0002944178154,
		5.018343846e-6, 2.912888678e-8, 3.349412694e-11,
	],
	[
		0.01360544218, 0.01417161344, 0.01479073498, 0.01547065803, 0.01622085529,
		0.0170528561, 0.01798082653, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0.5454824671, 0.2917423803, 0.04995225862, 0.003432311078, 9.659645978e-5,
		9.972000955e-7, 2.63989569e-9,
	],
	[
		0.01360544218, 0.01417161344, 0.01479073498, 0.01547065803, 0.01622085529,
		0.0170528561, 0.01798082653, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0.6192861244, 0.2412151187, 0.02887503644, 0.001308850102, 2.178312806e-5,
		1.006060372e-7,
	],
	[
		0.01360544218, 0.01417161344, 0.01479073498, 0.01547065803, 0.01622085529,
		0.0170528561, 0.01798082653, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0.7009702931, 0.1761958772, 0.01319734325, 0.0003410269695, 2.472961201e-6,
	],
	[
		0.006802721088, 0.007133043374, 0.007497022872, 0.007899993561,
		0.008348459124, 0.008850426199, 0.009415856131, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0.7911842985, 0.1456557951, 0.007122068973, 9.03151484e-5,
	],
	[
		0.006802721088, 0.007133043374, 0.007497022872, 0.007899993561,
		0.008348459124, 0.008850426199, 0.009415856131, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0.8397362302, 0.1018519094, 0.002464338139,
	],
	[
		0.006802721088, 0.007133043374, 0.007497022872, 0.007899993561,
		0.008348459124, 0.008850426199, 0.009415856131, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0.8906621848, 0.05339029282,
	],
	[
		0.006802721088, 0.007133043374, 0.007497022872, 0.007899993561,
		0.008348459124, 0.008850426199, 0.009415856131, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		0, 0, 0, 0, 0, 0, 0, 0, 0, 0.9440524777,
	],
];

const NBA_CHANCES = [
	...new Array(7).fill(10),
	...new Array(7).fill(7),
	...new Array(4).fill(4),
	...new Array(4).fill(2),
	...new Array(4).fill(1),
];

describe("getTieredChances", () => {
	test("30 teams: 26 in the lottery in tiers of 7/7/4/4/4 with 10/7/4/2/1 balls", () => {
		const chances = getTieredChances(26);
		assert.deepStrictEqual(chances, NBA_CHANCES);
		assert.strictEqual(Math.sumPrecise(chances), 147);
	});

	test("other league sizes keep the shape", () => {
		assert.deepStrictEqual(getTieredChances(16), [
			...new Array(4).fill(10),
			...new Array(4).fill(7),
			...new Array(3).fill(4),
			...new Array(3).fill(2),
			...new Array(2).fill(1),
		]);
	});
});

test("odds match Dominic's sheet", () => {
	const draftLotteryResult: DraftLotteryResult<false> = {
		season: 2026,
		draftType: "tiered",
		result: NBA_CHANCES.map((chances, i) => ({
			tid: i,
			originalTid: i,
			chances,
			pick: undefined,
			dpid: i,
		})),
	};
	const { tooSlow, probs } = getDraftLotteryProbs(
		draftLotteryResult,
		"tiered",
		7,
	);
	assert.isFalse(tooSlow);
	for (let slot = 0; slot < 26; slot++) {
		for (let pick = 0; pick < 26; pick++) {
			assert.closeTo(
				probs![slot]![pick] ?? 0,
				SHEET_ODDS[slot]![pick]!,
				1e-9,
				`slot ${slot + 1}, pick ${pick + 1}`,
			);
		}
	}
});

test("exact odds when nearly every team has its own bonus", () => {
	const result = NBA_CHANCES.map((chances, i) => ({
		tid: i,
		originalTid: i,
		chances: chances * (1 + 0.125 * i),
		pick: undefined,
		dpid: i,
	}));
	const { tooSlow, probs } = getDraftLotteryProbs(
		{ season: 2026, draftType: "tiered", result },
		"tiered",
		7,
	);
	assert.isFalse(tooSlow);
	const total = Math.sumPrecise(result.map((row) => row.chances));
	for (const [i, row] of result.entries()) {
		assert.closeTo(probs![i]![0]!, row.chances / total, 1e-12);
		assert.closeTo(Math.sumPrecise(probs![i]!.map((x) => x ?? 0)), 1, 1e-12);
	}
});

describe("projected conference finals", () => {
	// Two conferences of 8: tids 0-7 in one, 8-15 in the other, best seed first
	const t = (tid: number, won = 0): PlayoffSeriesTeam => ({
		tid,
		cid: tid < 8 ? 0 : 1,
		seed: (tid % 8) + 1,
		won,
	});
	const bracket = [
		[0, 7],
		[3, 4],
		[1, 6],
		[2, 5],
		[8, 15],
		[11, 12],
		[9, 14],
		[10, 13],
	] as const;

	// The first conference has all the best records
	const tidsByRecord = Array.from({ length: 16 }, (_, i) => i);
	const project = (
		series: Parameters<typeof projectTieredFinalFour>[0]["series"],
		reseed = false,
	) =>
		projectTieredFinalFour({ byConf: 2, reseed, series, tidsByRecord }).then(
			(tids) => tids.toSorted((a, b) => a - b),
		);

	for (const reseed of [false, true]) {
		test(`the best two of each conference before a game is played, reseed ${reseed}`, async () => {
			assert.deepStrictEqual(
				await project(
					[bracket.map(([a, b]) => ({ home: t(a), away: t(b) })), [], [], []],
					reseed,
				),
				[0, 1, 8, 9],
			);
		});
	}

	test("follows the series: the team ahead goes through", async () => {
		const first = bracket.map(([a, b]) => ({ home: t(a, 2), away: t(b, 2) }));
		// The 1 seed is behind and the 9 (2 seed) is out
		first[0] = { home: t(0, 1), away: t(7, 3) };
		first[6] = { home: t(9, 3), away: t(14, 4) };
		assert.deepStrictEqual(await project([first, [], [], []]), [1, 3, 8, 10]);
	});

	test("second round, then the conference finals themselves", async () => {
		const first = bracket.map(([a, b]) => ({ home: t(a, 4), away: t(b, 0) }));
		const second = [
			{ home: t(0, 3), away: t(3, 4) },
			{ home: t(1), away: t(2) },
			{ home: t(8), away: t(11) },
			{ home: t(9, 1), away: t(10, 2) },
		];
		assert.deepStrictEqual(
			await project([first, second, [], []]),
			[1, 3, 8, 10],
		);

		const conferenceFinals = [
			{ home: t(2), away: t(3) },
			{ home: t(10), away: t(11) },
		];
		assert.deepStrictEqual(
			await project([first, second, conferenceFinals, []]),
			[2, 3, 10, 11],
		);
		assert.deepStrictEqual(
			await project([
				first,
				second,
				conferenceFinals,
				[{ home: t(2), away: t(11) }],
			]),
			[2, 3, 10, 11],
		);
	});
});

describe("draft order", () => {
	beforeAll(async () => {
		resetG();
		idb.league = mockIDBLeague();
		await loadTeamSeasons();
	});
	afterAll(() => {
		// @ts-expect-error
		idb.league = undefined;
	});

	test("trade values: everybody outside the final four has a shot at the top 7", async () => {
		const probs = await getSlotPickProbs({
			season: g.get("season"),
			draftType: "tiered",
			round: 1,
			numTeams: 30,
		});
		for (let slot = 0; slot < 26; slot++) {
			assert.closeTo(probs[slot]![0]!, NBA_CHANCES[slot]! / 147, 1e-9);
		}
		for (let slot = 26; slot < 30; slot++) {
			assert.strictEqual(probs[slot]![slot], 1);
		}
	});

	test("during the season, the best two of each conference are out of it", async () => {
		const season = g.get("season");
		g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
		const teamSeasons = (await idb.cache.teamSeasons.getAll()).filter(
			(ts) => ts.season === season,
		);
		const roundsWon = new Map(
			teamSeasons.map((ts) => [ts.tid, ts.playoffRoundsWon]),
		);
		for (const ts of teamSeasons) {
			ts.playoffRoundsWon = -1;
			await idb.cache.teamSeasons.put(ts);
		}

		const { draftLotteryResult } = await draft.genOrder(
			true,
			undefined,
			"tiered",
		);
		const lotteryTids = draftLotteryResult!.result.map(
			(row) => row.originalTid,
		);
		assert.strictEqual(lotteryTids.length, 26);
		for (const cid of [0, 1]) {
			const winps = teamSeasons
				.filter((ts) => ts.cid === cid)
				.map((ts) => ({
					out: !lotteryTids.includes(ts.tid),
					winp: ts.won / (ts.won + ts.lost),
				}));
			const out = winps.filter((row) => row.out);
			assert.strictEqual(out.length, 2);
			const lowestOut = Math.min(...out.map((row) => row.winp));
			assert(winps.every((row) => row.out || row.winp <= lowestOut));
		}

		for (const ts of teamSeasons) {
			ts.playoffRoundsWon = roundsWon.get(ts.tid)!;
			await idb.cache.teamSeasons.put(ts);
		}
	});

	test("lottery after the playoffs, with bonus balls", async () => {
		const season = g.get("season");
		g.setWithoutSavingToDB("phase", PHASE.DRAFT_LOTTERY);

		// The fixture has 16 playoff teams that all lost in the first round. Play the rest of the bracket out
		const teamSeasons = (await idb.cache.teamSeasons.getAll()).filter(
			(ts) => ts.season === season,
		);
		const playoffTeamSeasons = teamSeasons.filter(
			(ts) => ts.playoffRoundsWon >= 0,
		);
		assert.strictEqual(playoffTeamSeasons.length, 16);
		const roundsWon = [
			...new Array(8).fill(0),
			...new Array(4).fill(1),
			2,
			2,
			3,
			4,
		];
		for (const [i, ts] of playoffTeamSeasons.entries()) {
			ts.playoffRoundsWon = roundsWon[i]!;
			await idb.cache.teamSeasons.put(ts);
		}
		const roundsWonByTid = new Map(
			teamSeasons.map((ts) => [ts.tid, ts.playoffRoundsWon]),
		);
		const winpByTid = new Map(
			teamSeasons.map((ts) => [ts.tid, ts.won / (ts.won + ts.lost)]),
		);

		// Some teams come in with dry years
		const dryYearsByTid = new Map<number, number>();
		for (const t of await idb.cache.teams.getAll()) {
			const dryYears = t.tid % 4;
			dryYearsByTid.set(t.tid, dryYears);
			t.draftLottery = { type: "tiered", dryYears };
			await idb.cache.teams.put(t);
		}

		const runLottery = async () => {
			const { draftLotteryResult } = await draft.genOrder(
				false,
				undefined,
				"tiered",
			);
			assert(draftLotteryResult);
			const result = draftLotteryResult.result;
			assert.strictEqual(result.length, 26);

			// Everybody but the conference finalists, purely by record, worst first
			for (const [i, row] of result.entries()) {
				assert(roundsWonByTid.get(row.originalTid)! < 2);
				if (i > 0) {
					assert(
						winpByTid.get(row.originalTid)! >=
							winpByTid.get(result[i - 1]!.originalTid)!,
					);
				}
			}

			// Tier balls by spot (ties are not split), times each team's bonus
			for (const [i, row] of result.entries()) {
				const bonus = 1 + 0.125 * dryYearsByTid.get(row.originalTid)!;
				assert.closeTo(row.chances, NBA_CHANCES[i]! * bonus, 0.001, `row ${i}`);
			}

			const draftPicks = await draft.getOrder();
			const firstRound = draftPicks
				.filter((dp) => dp.round === 1)
				.map((dp) => dp.originalTid);
			assert.strictEqual(firstRound.length, 30);

			// 7 drawn, then the rest of the lottery by record
			const lotteryTids = result.map((row) => row.originalTid);
			const drawn = firstRound.slice(0, 7);
			for (const tid of drawn) {
				assert(lotteryTids.includes(tid));
			}
			assert.deepStrictEqual(
				firstRound.slice(7, 26),
				lotteryTids.filter((tid) => !drawn.includes(tid)),
			);

			// Then conference finals losers, finals loser, champion
			assert.deepStrictEqual(
				firstRound.slice(26).map((tid) => roundsWonByTid.get(tid)),
				[2, 2, 3, 4],
			);

			// Dry years: top 7 and conference finalists start over, everybody else adds one
			for (const t of await idb.cache.teams.getAll()) {
				assert(t.draftLottery?.type === "tiered");
				const expected =
					drawn.includes(t.tid) || roundsWonByTid.get(t.tid)! >= 2
						? 0
						: dryYearsByTid.get(t.tid)! + 1;
				assert.strictEqual(t.draftLottery.dryYears, expected, `tid ${t.tid}`);
			}
		};

		await runLottery();

		// Running this season's lottery again counts the season once, from the same starting point
		await runLottery();
	});
});

describe("switching to the tiered lottery", () => {
	beforeAll(() => {
		idb.league = mockIDBLeague();
	});
	afterAll(() => {
		// @ts-expect-error
		idb.league = undefined;
	});

	// 12 teams. Last season (S-1) from its lottery result, the two before from
	// the drafted players, and S-4's draft only partly on record, so the count
	// stops there.
	const setUpHistory = async (phase: Phase) => {
		resetG();
		g.setWithoutSavingToDB("phase", phase);
		const S = g.get("season");
		const numTeams = 12;
		const cf = g.get("numGamesPlayoffSeries", "current").length - 2;

		const seasons: Record<
			number,
			{ top7: number[]; cf: number[]; missing?: number[] }
		> = {
			[S - 1]: { top7: [3, 6, 7, 8, 9, 10, 11], cf: [2] },
			[S - 2]: { top7: [1, 6, 7, 8, 9, 10, 11], cf: [5] },
			[S - 3]: { top7: [6, 7, 8, 9, 10, 11, 2], cf: [], missing: [4] },
			[S - 4]: { top7: [6, 7, 8], cf: [] },
		};

		const teamSeasons = [];
		const players = [];
		let rid = 0;
		let pid = 0;
		for (const [seasonString, info] of Object.entries(seasons)) {
			const season = Number(seasonString);
			for (let tid = 0; tid < numTeams; tid++) {
				if (info.missing?.includes(tid)) {
					continue;
				}
				teamSeasons.push({
					rid: rid++,
					tid,
					season,
					playoffRoundsWon: info.cf.includes(tid) ? cf : -1,
				});
			}
			if (season !== S - 1) {
				for (const [i, originalTid] of info.top7.entries()) {
					players.push({
						pid: pid++,
						tid: 0,
						draft: {
							year: season,
							round: 1,
							pick: i + 1,
							tid: originalTid,
							originalTid,
						},
					});
				}
			}
		}

		// Tid 3's pick won last season's lottery for tid 0, which keeps going
		const draftLotteryResults = [
			{
				season: S - 1,
				draftType: "nba2019",
				result: seasons[S - 1]!.top7.map((originalTid, i) => ({
					tid: originalTid === 3 ? 0 : originalTid,
					originalTid,
					chances: 10,
					pick: i + 1,
					dpid: i,
				})),
			},
		];

		await resetCache({
			teams: Array.from({ length: numTeams }, (_, tid) => ({
				tid,
				disabled: false,
			})) as any,
			teamSeasons: teamSeasons as any,
			players: players as any,
		});
		for (const row of draftLotteryResults) {
			await idb.cache.draftLotteryResults.put(row as any);
		}

		return S;
	};

	const getCounts = async () => {
		const teams = await idb.cache.teams.getAll();
		return teams.map((t) => {
			assert(t.draftLottery?.type === "tiered");
			return t.draftLottery;
		});
	};

	test("teams carry over their dry years from past lotteries", async () => {
		const S = await setUpHistory(PHASE.REGULAR_SEASON);
		await initializeTiered();
		const counts = await getCounts();

		// 0: three dry seasons, then S-4 isn't on record. 1: top 7 in S-2. 2: conference finals in S-1. 3: its pick went top 7 in S-1 (traded away). 4: no team in S-3. 5: conference finals in S-2.
		assert.deepStrictEqual(
			counts.map((c) => c.dryYears),
			[3, 1, 0, 0, 2, 1, 0, 0, 0, 0, 0, 0],
		);
		for (const c of counts) {
			assert.strictEqual(c.season, S - 1);
		}

		// This season's lottery uses them
		for (const [tid, c] of counts.entries()) {
			assert.strictEqual(
				getDryYears({ draftLottery: c }),
				c.dryYears,
				`tid ${tid}`,
			);
		}
	});

	test("after this season's lottery, it counts too", async () => {
		const S = await setUpHistory(PHASE.DRAFT);

		// This season's lottery: tids 0 and 4 dry again, tid 1 drawn
		const top7 = [1, 6, 7, 8, 9, 10, 11];
		for (let tid = 0; tid < 12; tid++) {
			await idb.cache.teamSeasons.put({
				rid: 1000 + tid,
				tid,
				season: S,
				playoffRoundsWon: tid === 3 ? 2 : -1,
			} as any);
		}
		for (const [i, originalTid] of top7.entries()) {
			await idb.cache.draftPicks.put({
				dpid: 100 + i,
				tid: originalTid,
				originalTid,
				round: 1,
				pick: i + 1,
				season: S,
			} as any);
		}

		await initializeTiered();
		const counts = await getCounts();
		assert.deepStrictEqual(
			counts.map((c) => c.dryYears),
			[4, 0, 1, 0, 3, 2, 0, 0, 0, 0, 0, 0],
		);
		for (const c of counts) {
			assert.strictEqual(c.season, S);
		}

		// The lottery that just ran used the counts from before it
		assert.deepStrictEqual(
			counts.map((c) => getDryYears({ draftLottery: c })),
			[3, 1, 0, 0, 2, 1, 0, 0, 0, 0, 0, 0],
		);
	});

	test("a league with no past lotteries starts everybody at 0, and existing counts stay", async () => {
		resetG();
		await resetCache({
			teams: [
				{ tid: 0, disabled: false },
				{
					tid: 1,
					disabled: false,
					draftLottery: { type: "tiered", dryYears: 5 },
				},
			] as any,
		});
		await initializeTiered();
		const teams = await idb.cache.teams.getAll();
		assert.strictEqual(getDryYears(teams[0]!), 0);
		assert.strictEqual(getDryYears(teams[1]!), 5);
	});
});
