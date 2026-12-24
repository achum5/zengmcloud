import { assert, describe, test } from "vitest";
import type { Game } from "../../common/types.ts";
import { seasonTrends, settledAt, type TrendMan } from "./newsTrends.ts";

const NAMES = ["Kings", "Heat", "Bulls", "Nets"];
const line = (pid: number, pts: number, extra = {}) => ({
	pid,
	name: `Man ${pid}`,
	min: 30,
	pts,
	orb: 1,
	drb: 1,
	ast: 1,
	tp: 0,
	...extra,
});

const season = (
	{
		lastSeason = new Map(),
		men = new Map(),
		series,
	}: {
		lastSeason?: Map<number, { won: number; lost: number }>;
		men?: Map<number, TrendMan>;
		series?: Parameters<typeof seasonTrends>[0]["seriesOf"];
	} = {},
	// Each: the winner, the loser, and the winner's men.
	games: [day: number, W: number, L: number, players?: any[]][],
	playoffs = false,
) => {
	const trends = seasonTrends({
		club: (tid) => ({ tid, name: NAMES[tid]! }),
		confs: new Map(
			NAMES.map((_, tid) => [
				tid,
				{ cid: tid % 2, name: tid % 2 === 0 ? "Western" : "Eastern" },
			]),
		),
		lastSeason,
		men,
		numGames: 82,
		seriesOf: series ?? (() => undefined),
	});
	for (const [gid, [day, W, L, players = []]] of games.entries()) {
		trends.played({
			gid,
			day,
			playoffs,
			teams: [
				{ tid: W, pts: 100, players },
				{ tid: L, pts: 90, players: [] },
			],
		} as unknown as Game);
	}
	trends.done();
	return [...trends.out].flatMap(([day, list]) =>
		list.map(({ story }) => ({ day, ...story })),
	);
};
const heads = (list: { headline: string }[]) => list.map((x) => x.headline);
const nights = (n: number, W: number, L: number, from = 1) =>
	Array.from({ length: n }, (_, i): [number, number, number] => [
		from + i,
		W,
		L,
	]);

describe("worker/util/newsTrends", () => {
	test("a record says more the more of the season is behind it", () => {
		assert.strictEqual(settledAt(0, 82), 0);
		assert.isBelow(settledAt(3, 82), 0.25);
		assert.isAbove(settledAt(41, 82), 0.7);
		assert.closeTo(settledAt(5, 10), settledAt(41, 82), 1e-9);
	});

	test("the last unbeaten team and the last without a win, once", () => {
		const told = season({}, [
			...nights(1, 2, 3),
			...nights(1, 3, 2, 2),
			...nights(8, 0, 1, 3),
		]);
		assert.deepStrictEqual(heads(told.filter((x) => x.topic === "unbeaten")), [
			"Kings last unbeaten team at 5-0",
			"Heat only team without a win at 0-5",
		]);
	});

	test("a streak at round numbers, and the end of a long one", () => {
		const told = season({}, [[1, 1, 0], ...nights(10, 0, 1, 2), [12, 1, 0]]);
		const streaks = heads(told.filter((x) => x.kind === "streak"));
		assert.include(streaks, "Kings win 7th straight");
		assert.include(streaks, "Kings win 10th straight");
		const at = (n: string) =>
			told.find((x) => x.headline === `Kings win ${n} straight`)!;
		assert.isUndefined(at("6th"));
		// In between, only how things stand.
		assert.isBelow(at("9th").weight, at("7th").weight);
		// Till they play again.
		assert.strictEqual(at("7th").until, at("7th").day + 1);
		assert.include(streaks, "Heat lose 8th straight");
		assert.include(streaks, "Kings' win streak ends at 10");
		assert.include(streaks, "Heat end 10-game losing streak");
	});

	test("a start nobody saw coming is told against last season", () => {
		const told = season({ lastSeason: new Map([[0, { won: 20, lost: 62 }]]) }, [
			...nights(10, 0, 1),
		]);
		assert.include(heads(told), "Kings off to 10-0 start after 20-62 season");
	});

	test("first place weighs next to nothing early on", () => {
		const after = (n: number) =>
			season({}, [
				...nights(n, 2, 1),
				...nights(n, 0, 3, 2 * n),
				[4 * n, 0, 2],
			]).find((x) => x.topic === "first" && x.tids[0] === 0)!.weight;
		assert.isBelow(after(2), 19);
		assert.isAbove(after(30), 28);
	});

	test("debuts: a top pick's, and a man's on his new team", () => {
		const men = new Map<number, TrendMan>([
			[1, { pick: 1 }],
			[2, { lastTid: 3 }],
			[3, { lastTid: 0 }],
		]);
		const told = season({ men }, [
			[1, 0, 1, [line(1, 22), line(2, 6), line(3, 20)]],
			[2, 0, 1, [line(1, 22), line(2, 30), line(3, 20)]],
			// (Traded.)
			[3, 2, 1, [line(3, 18)]],
		]);
		assert.deepStrictEqual(heads(told.filter((x) => x.topic === "debut")), [
			"No. 1 pick Man 1 scores 22 in debut",
			"Man 2 makes Kings debut",
			"Man 3 scores 18 in Bulls debut",
		]);
	});

	test("a scorer's run, and a career mark, the night they come", () => {
		const men = new Map<number, TrendMan>([
			[1, { past: { pts: 19900, reb: 0, ast: 0, tp: 0 } }],
		]);
		const told = season(
			{ men },
			nights(6, 0, 1).map(([day, W, L]) => [day, W, L, [line(1, 35)]]),
		);
		const about = told.filter((x) => x.topic === "run" || x.topic === "mark");
		assert.deepStrictEqual(
			about.map((x) => [x.day, x.headline]),
			[
				[3, "Man 1 reaches 20,000 career points"],
				[5, "Man 1 scores 30 in 5th straight game"],
				[6, "Man 1 scores 30 in 6th straight game"],
			],
		);
	});

	test("a series is told once won, and its last game coming", () => {
		const series = () => ({
			round: 2,
			numRounds: 4,
			toWin: 4,
			seeds: new Map([
				[0, 6],
				[1, 1],
			]),
			byConf: true,
		});
		const list = [...nights(3, 1, 0), ...nights(4, 0, 1, 4)] as Parameters<
			typeof season
		>[1];
		assert.deepStrictEqual(heads(season({ series }, list, true)), [
			"Heat one win from Finals, up 3-0 on Kings",
			"Kings force Game 7 against Heat",
			"No. 6 Kings upset No. 1 Heat in 7, reach Finals",
		]);
		assert.deepStrictEqual(heads(season({ series }, nights(4, 1, 0), true)), [
			"Heat one win from Finals, up 3-0 on Kings",
			"Heat sweep Kings, reach Finals",
		]);
	});
});
