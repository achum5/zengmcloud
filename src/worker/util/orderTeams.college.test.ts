import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { orderTeams } from "./orderTeams.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { schoolTid } from "../../common/college.ts";
import type { HeadToHead } from "../../common/types.ts";

// The college level's conference standings: BBGM's orderTeams with
// `college` (conference record first, COLLEGE_TIEBREAKERS).

// A past season: the efficiency margins are the ones saved on the schools'
// rows when it ended.
const SEASON = 2027;
beforeEach(() => {
	g.setWithoutSavingToDB("season", SEASON + 1);
});

// [sid, wonConf, lostConf, won, lost]
type Row = [number, number, number, number, number];
const teamsOf = (list: Row[], confSeeds: number[] = []) =>
	list.map(([sid, wonConf, lostConf, won, lost], i) => ({
		tid: schoolTid(sid),
		seasonAttrs: {
			cid: 3,
			did: 3,
			won,
			lost,
			otl: 0,
			tied: 0,
			winp: won + lost > 0 ? won / (won + lost) : 0,
			pts: 0,
			wonDiv: 0,
			lostDiv: 0,
			otlDiv: 0,
			tiedDiv: 0,
			wonConf,
			lostConf,
			otlConf: 0,
			tiedConf: 0,
			confSeed: confSeeds[i],
		},
		stats: { gp: won + lost, pts: 0, oppPts: 0 },
	}));

// Games between schools (by sid): [winner, loser] each.
const headToHeadOf = (games: [number, number][]): HeadToHead => {
	const regularSeason: HeadToHead["regularSeason"] = {};
	for (const [w, l] of games) {
		const [a, b] = [schoolTid(w), schoolTid(l)].sort((x, y) => x - y) as [
			number,
			number,
		];
		regularSeason[a] ??= {};
		const r = (regularSeason[a][b] ??= {
			won: 0,
			lost: 0,
			tied: 0,
			otl: 0,
			otw: 0,
			pts: 0,
			oppPts: 0,
		});
		if (a === schoolTid(w)) {
			r.won += 1;
		} else {
			r.lost += 1;
		}
	}
	return { season: SEASON, regularSeason, playoffs: {} };
};

const order = async (
	list: Row[],
	games: [number, number][] = [],
	rating: Record<number, number> = {},
) => {
	vi.spyOn(idb.merged.headToHeads, "get").mockResolvedValue(
		headToHeadOf(games),
	);
	vi.spyOn(idb.merged.teamSeasons, "getAll").mockResolvedValue(
		Object.entries(rating).map(([sid, margin]) => ({
			tid: schoolTid(Number(sid)),
			eff: { o: 100 + margin, d: 100 },
		})) as any,
	);
	const teams = teamsOf(list);
	const sorted = await orderTeams(teams, teams, {
		addTiebreakersField: true,
		college: true,
		season: SEASON,
	});
	return sorted.map((t) => [t.tid - schoolTid(0), t.tiebreaker]);
};

afterEach(() => {
	vi.restoreAllMocks();
});

describe("orderTeams, college conference standings", () => {
	test("conference record first, not overall", async () => {
		expect(
			await order([
				[1, 10, 8, 22, 10],
				[2, 12, 6, 18, 13],
				[3, 14, 4, 20, 11],
			]),
		).toEqual([
			[3, undefined],
			[2, undefined],
			[1, undefined],
		]);
	});

	test("two tied: the game between them", async () => {
		expect(
			await order(
				[
					[1, 12, 6, 25, 6],
					[2, 12, 6, 20, 11],
				],
				[[2, 1]],
			),
		).toEqual([
			[2, "headToHeadRecord"],
			[1, undefined],
		]);
	});

	test("two tied and split: record against the top school", async () => {
		expect(
			await order(
				[
					[1, 15, 3, 27, 4],
					[2, 12, 6, 25, 6],
					[3, 12, 6, 20, 11],
				],
				[
					[2, 3],
					[3, 2],
					[3, 1],
					[1, 2],
				],
			),
		).toEqual([
			[1, undefined],
			[3, "recordVsAbove"],
			[2, undefined],
		]);
	});

	test("against the ties below, taken together, once every tied school has played them", async () => {
		// 2 and 3 split; neither played 1 (above); against 4 and 5 (tied
		// below) 3 is 2-0 and 2 is 1-1.
		expect(
			await order(
				[
					[1, 15, 3, 27, 4],
					[2, 12, 6, 25, 6],
					[3, 12, 6, 20, 11],
					[4, 9, 9, 15, 15],
					[5, 9, 9, 16, 14],
				],
				[
					[2, 3],
					[3, 2],
					[3, 4],
					[3, 5],
					[2, 4],
					[5, 2],
					[4, 5],
				],
			),
		).toEqual([
			[1, undefined],
			[3, "recordVsAbove"],
			[2, undefined],
			[4, "headToHeadRecord"],
			[5, undefined],
		]);
	});

	test("three tied: their combined games, then the two left start over", async () => {
		// 4 beat 5 and 6 (2-0 among them); 5 beat 6.
		expect(
			await order(
				[
					[5, 11, 7, 22, 9],
					[6, 11, 7, 21, 10],
					[4, 11, 7, 20, 11],
				],
				[
					[4, 5],
					[4, 6],
					[5, 6],
				],
			),
		).toEqual([
			[4, "headToHeadRecord"],
			[5, "headToHeadRecord"],
			[6, undefined],
		]);
	});

	test("before league play: overall record, then efficiency margin", async () => {
		expect(
			await order(
				[
					[1, 0, 0, 9, 4],
					[2, 0, 0, 12, 1],
					[3, 0, 0, 9, 4],
				],
				[],
				{ 1: 5, 2: 1, 3: 12 },
			),
		).toEqual([
			[2, "overallRecord"],
			[3, "efficiencyMargin"],
			[1, undefined],
		]);
	});

	test("seeds, once its tournament is seeded", async () => {
		const teams = teamsOf(
			[
				[1, 12, 6, 25, 6],
				[2, 12, 6, 20, 11],
				[3, 14, 4, 20, 11],
			],
			[3, 1, 2],
		);
		const sorted = await orderTeams(teams, teams, {
			college: true,
			season: SEASON,
		});
		expect(sorted.map((t) => t.seasonAttrs.confSeed)).toEqual([1, 2, 3]);
	});
});
