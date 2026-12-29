import { assert, describe, test } from "vitest";
import { PHASE } from "../../common/constants.ts";
import type { TradeReasons, TradeReasonsPlayer } from "../../common/types.ts";
import { explainTrade } from "./tradeExplanation.ts";

// WHAT A TEAM SAYS ABOUT ITS TRADE: only what it went by (event.reasons),
// whichever way it is worded.

const SEASON = 2028;

const player = (
	pid: number,
	info: Partial<TradeReasonsPlayer> = {},
): TradeReasonsPlayer => ({
	pid,
	age: 27,
	use: 0.1,
	rank: 2,
	leagueRank: 60,
	growth: -4,
	seasons: 2,
	...info,
});

const asset = (pid: number, name: string, amount = 10_000, exp = 2030) => ({
	pid,
	name,
	contract: { amount, exp },
});

const first = (season: number, dpid = season) => ({
	dpid,
	season,
	round: 1,
	originalTid: 3,
});

const side = (info: Partial<TradeReasons>): TradeReasons => ({
	from: SEASON,
	before: [0, 0.002, 0.003, 0.005, 0.01],
	after: [0, 0.001, 0.002, 0.006, 0.02],
	price: 0.1,
	record: { season: SEASON, won: 12, lost: 31 },
	gets: [],
	gives: [],
	...info,
});

// Every wording of it.
const allWays = (
	info: Omit<
		Parameters<typeof explainTrade>[0],
		"season" | "seed" | "phase"
	> & {
		phase?: number;
	},
) => {
	const ways = new Set<string>();
	for (let seed = 0; seed < 300; seed++) {
		ways.add(
			explainTrade({
				season: SEASON,
				phase: PHASE.REGULAR_SEASON,
				...info,
				seed,
			} as Parameters<typeof explainTrade>[0]),
		);
	}
	for (const way of ways) {
		assert.match(way, /^[A-Z].*\.$/);
		assert.notMatch(way, /undefined|NaN|Infinity|null|\.\.| {2}/);
	}
	return [...ways];
};

const none = { players: [], picks: [] };

describe("tradeExplanation", () => {
	test("a losing team selling for firsts says so, with its record and the picks it got", () => {
		const ways = allWays({
			reasons: side({ gives: [player(1, { seasons: 8 })] }),
			got: { players: [], picks: [first(2030), first(2031), first(2034)] },
			gave: { players: [asset(1, "Killian Hayes")], picks: [] },
			gender: "male",
		});
		assert.isAbove(ways.length, 10);
		for (const way of ways) {
			assert.include(way, "12-31");
			assert.include(way, "Killian Hayes");
			assert.match(way, /[Tt]hree first-round picks between 2030 and 2034/);
			assert.include(way, "eight seasons");
			// He would re-sign: no word of losing him.
			assert.notMatch(way, /contract is up|free agent/);
		}
	});

	test("the risk of losing a player is said only where the team counted on it", () => {
		const said = (stay: number | undefined) =>
			allWays({
				reasons: side({ gives: [player(1, { stay })] }),
				got: { players: [], picks: [first(2030)] },
				gave: {
					players: [asset(1, "Alex Sarr", 9000, SEASON)],
					picks: [],
				},
				gender: "male",
			}).map((way) => /contract is up|free agent/.test(way));
		assert.isTrue(said(0.3).every(Boolean));
		assert.isFalse(said(0.95).some(Boolean));
	});

	test("only a team with a real chance talks about winning a championship", () => {
		const buys = (after: number[], record: TradeReasons["record"]) =>
			allWays({
				reasons: side({
					before: after.map((p) => p * 0.7),
					after,
					record,
					price: -0.1,
					gets: [player(1)],
				}),
				got: { players: [asset(1, "Killian Hayes")], picks: [] },
				gave: { players: [], picks: [first(2030), first(2031)] },
				gender: "male",
			});
		for (const way of buys([0.5, 0.4, 0.2], {
			season: SEASON,
			won: 50,
			lost: 14,
		})) {
			assert.include(way, "championship");
			assert.match(way, /two first-round picks/i);
		}
		for (const way of buys([0.004, 0.006, 0.004], {
			season: SEASON,
			won: 18,
			lost: 25,
		})) {
			assert.notMatch(way, /can win a championship|competing for champ/);
		}
	});

	test("a contract the team was better off without is the reason given", () => {
		for (const way of allWays({
			reasons: side({ gives: [player(1, { use: -0.02 })] }),
			got: { players: [], picks: [] },
			gave: { players: [asset(1, "Frank Ntilikina", 39_000, 2031)], picks: [] },
			gender: "male",
		})) {
			assert.include(way, "$39 million a year through 2031");
		}
	});

	test("cap room and roster places are named as what they were for", () => {
		const said = (why: TradeReasons["why"]) =>
			allWays({
				reasons: side({ why, gives: [player(1)] }),
				got: none,
				gave: { players: [asset(1, "Tyreke Evans", 24_000, 2030)], picks: [] },
				phase: PHASE.RESIGN_PLAYERS,
				gender: "male",
			});
		for (const way of said("room")) {
			assert.include(way, "cap room");
		}
		for (const way of said("place")) {
			assert.include(way, "roster spots");
		}
	});

	test("every kind of deal has something to say, and women are she", () => {
		const ways = [
			// Bench for bench, a player for nothing, picks for picks.
			...allWays({
				reasons: side({
					gives: [player(1, { rank: 14, leagueRank: 400, use: -0.001 })],
					gets: [player(2, { rank: 15, leagueRank: 420, use: -0.001 })],
				}),
				got: { players: [asset(2, "Ann Lee Jr.")], picks: [] },
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender: "female",
			}),
			...allWays({
				reasons: side({ gives: [player(1, { rank: 15, leagueRank: 480 })] }),
				got: none,
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender: "female",
			}),
			...allWays({
				reasons: side({ picks: { 5: 4, 6: 9 } }),
				got: { players: [], picks: [first(SEASON, 5)] },
				gave: { players: [], picks: [first(SEASON, 6), first(2031)] },
				phase: PHASE.DRAFT,
				gender: "female",
			}),
			...allWays({
				reasons: side({ gives: [player(1, { age: 31, seasons: 6 })] }),
				got: { players: [], picks: [first(2030)] },
				gave: { players: [asset(1, "Bo Day")], picks: [] },
				gender: "female",
			}),
		];
		for (const way of ways) {
			assert.notMatch(way, /\b(he|him|his)\b/i);
		}
	});
});
