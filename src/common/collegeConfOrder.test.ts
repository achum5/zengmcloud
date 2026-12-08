import { describe, expect, test } from "vitest";
import { orderConference, schoolTid } from "./college.ts";

// [sid, wonConf, lostConf, won, lost]
const rows = (list: [number, number, number, number, number][]) =>
	list.map(([sid, wonConf, lostConf, won, lost]) => ({
		tid: schoolTid(sid),
		wonConf,
		lostConf,
		won,
		lost,
	}));

// Games between schools (by sid): [winner, loser] each.
const h2hOf = (games: [number, number][]) => (a: number, b: number) => {
	let won = 0;
	let lost = 0;
	for (const [w, l] of games) {
		if (schoolTid(w) === a && schoolTid(l) === b) {
			won += 1;
		} else if (schoolTid(w) === b && schoolTid(l) === a) {
			lost += 1;
		}
	}
	return won + lost > 0 ? ([won, lost] as const) : undefined;
};

const order = (
	list: Parameters<typeof rows>[0],
	games: [number, number][] = [],
	rating?: Record<number, number>,
) =>
	orderConference(rows(list), (sid) => `School ${sid}`, {
		h2h: h2hOf(games),
		rating: rating
			? (tid) => rating[list.find(([sid]) => schoolTid(sid) === tid)![0]]
			: undefined,
	}).map(({ row }) => list.find(([sid]) => schoolTid(sid) === row.tid)![0]);

describe("orderConference", () => {
	test("conference record first, not overall", () => {
		expect(
			order([
				[1, 10, 8, 22, 10],
				[2, 12, 6, 18, 13],
				[3, 14, 4, 20, 11],
			]),
		).toEqual([3, 2, 1]);
	});

	test("two tied: the game between them", () => {
		expect(
			order(
				[
					[1, 12, 6, 25, 6],
					[2, 12, 6, 20, 11],
				],
				[[2, 1]],
			),
		).toEqual([2, 1]);
	});

	test("two tied and split: record against the top school", () => {
		expect(
			order(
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
		).toEqual([1, 3, 2]);
	});

	test("three tied: their combined games, then the two left start over", () => {
		// 4 beat 5 and 6 (2-0 among them); 5 and 6 split the rest 1-1, 5 won
		// their game.
		expect(
			order(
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
		).toEqual([4, 5, 6]);
	});

	test("before league play: overall record, then the rating", () => {
		expect(
			order(
				[
					[1, 0, 0, 9, 4],
					[2, 0, 0, 12, 1],
					[3, 0, 0, 9, 4],
				],
				[],
				{ 1: 5, 2: 1, 3: 12 },
			),
		).toEqual([2, 3, 1]);
	});

	test("seeds, once a tournament is seeded", () => {
		const list = rows([
			[1, 12, 6, 25, 6],
			[2, 12, 6, 20, 11],
		]).map((row, i) => ({ ...row, confSeed: 2 - i }));
		expect(
			orderConference(list, () => "").map(({ row }) => row.confSeed),
		).toEqual([1, 2]);
	});
});
