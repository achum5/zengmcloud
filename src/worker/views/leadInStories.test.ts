import { assert, describe, test } from "vitest";
import {
	leadInStoriesOf,
	meetingsOf,
	outOf,
	placeRecordOf,
	tapeRanksOf,
	teamLeadersOf,
} from "./leadInStories.ts";

const man = (pid: number, pts: number, extra: any = {}) => ({
	pid,
	name: `P${pid}`,
	min: 30,
	pts,
	orb: 1,
	drb: 4,
	ast: pid % 7,
	...extra,
});
const game = (
	gid: number,
	day: number,
	home: [number, number],
	away: [number, number],
	men: [any[], any[]] = [[], []],
	playoffs = false,
) =>
	({
		gid,
		day,
		playoffs,
		teams: [
			{
				tid: home[0],
				pts: home[1],
				fg: 40,
				fga: 85,
				tp: 12,
				tpa: 34,
				orb: 10,
				drb: 33,
				ast: 24,
				players: men[0],
			},
			{
				tid: away[0],
				pts: away[1],
				fg: 38,
				fga: 88,
				tp: 10,
				tpa: 30,
				orb: 9,
				drb: 30,
				ast: 20,
				players: men[1],
			},
		],
	}) as any;

describe("the lead-in's story numbers, as they stood at the tip", () => {
	test("places among the level's teams: the most first, the fewest allowed first, ties share", () => {
		const watched = game(10, 5, [1, 0], [2, 0]);
		const played = [
			game(1, 1, [1, 120], [3, 100]),
			game(2, 2, [2, 110], [4, 110 - 1]),
			game(3, 3, [3, 110], [4, 90]),
			// (Its day, and after it: not counted.)
			game(9, 5, [1, 200], [4, 0]),
			game(11, 6, [2, 200], [4, 0]),
			watched,
		];
		const ranks = tapeRanksOf(watched, played);
		assert.strictEqual(ranks.get(1)!.pts, 1);
		assert.strictEqual(ranks.get(2)!.pts, 2);
		assert.strictEqual(ranks.get(3)!.pts, 3);
		assert.strictEqual(ranks.get(4)!.opp, 4);
		assert.strictEqual(ranks.get(1)!.opp, 1);
	});

	test("men out: hurt going in, not hurt in this game, not playing through it", () => {
		const out = outOf({
			tid: 1,
			pts: 0,
			players: [
				man(1, 0, { min: 0, injury: { type: "Torn ACL", gamesRemaining: 40 } }),
				man(2, 0, { min: 0, injury: { type: "Sore Knee", gamesRemaining: 2 } }),
				man(3, 10, {
					injury: { type: "Bruise", gamesRemaining: 3, newThisGame: true },
				}),
				man(4, 10, {
					injury: { type: "Sprain", gamesRemaining: 1, playingThrough: true },
				}),
				man(5, 10, { injury: { type: "Healthy", gamesRemaining: 0 } }),
			],
		} as any)!;
		assert.deepEqual(
			out.map((o) => [o.name, o.games]),
			[
				["P1", 40],
				["P2", 2],
			],
		);
	});

	test("meetings before this one, earliest first, road side's score first; home and road records", () => {
		const watched = game(10, 9, [1, 0], [2, 0]);
		const played = [
			game(5, 6, [1, 100], [2, 104]),
			game(2, 2, [2, 98], [1, 101]),
			game(3, 4, [1, 99], [3, 90]),
			game(12, 12, [2, 120], [1, 80]),
			watched,
		];
		assert.deepEqual(meetingsOf(watched, played), [
			{ at: "away", pts: [98, 101] },
			{ at: "home", pts: [104, 100] },
		]);
		assert.deepEqual(placeRecordOf(1, true, watched, played), [1, 1]);
		assert.deepEqual(placeRecordOf(2, false, watched, played), [1, 0]);
	});

	test("each side's leaders, road first, of those who played enough", () => {
		const home = [man(1, 30), man(2, 10, { ast: 12 }), man(3, 40)];
		const away = [man(4, 22), man(5, 18)];
		const watched = game(10, 9, [1, 0], [2, 0], [home, away]);
		const played = [
			game(
				1,
				1,
				[1, 100],
				[3, 90],
				[[man(1, 30), man(2, 10, { ast: 12 }), man(3, 40)], []],
			),
			game(
				2,
				2,
				[1, 100],
				[3, 90],
				[[man(1, 30), man(2, 10, { ast: 12 })], []],
			),
			game(
				3,
				3,
				[1, 100],
				[3, 90],
				[[man(1, 30), man(2, 10, { ast: 12 })], []],
			),
			game(4, 4, [2, 100], [3, 90], [[man(4, 22), man(5, 18)], []]),
			watched,
		];
		const [road, own] = teamLeadersOf(watched, played);
		assert.strictEqual(road![0]!.name, "P4");
		// (P3's 40 in one game of three: not enough games.)
		assert.deepEqual(
			own!.map((l) => [l.cat, l.pid]),
			[
				["pts", 1],
				["trb", 1],
				["ast", 2],
			],
		);
	});

	test("the whole of it: road side first, ranks only on the regular season's", () => {
		const watched = game(10, 9, [1, 0], [2, 0]);
		const played = [
			game(1, 1, [1, 100], [2, 90]),
			game(2, 2, [2, 100], [3, 90]),
			watched,
		];
		const data = leadInStoriesOf(watched, played, (tid) => `T${tid}`);
		assert.strictEqual(data.sides[0].tid, 2);
		assert.strictEqual(data.sides[1].tid, 1);
		assert.strictEqual(data.sides[0].tape!.gp, 2);
		assert.strictEqual(data.sides[1].tape!.ranks!.pts, 1);
		assert.deepEqual(data.meetings, [{ at: "home", pts: [90, 100] }]);
		assert.strictEqual(data.sides[0].recent![0]!.opp, "T3");
		assert.strictEqual(data.sides[0].streak, 1);
	});
});
