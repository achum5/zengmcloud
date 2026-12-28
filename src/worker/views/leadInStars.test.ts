import { assert, describe, test } from "vitest";
import { latelyOf, starsOf, type HisGame } from "./leadInStars.ts";

const man = (pid: number, pts: number, more: object = {}) => ({
	pid,
	name: `Man ${pid}`,
	gs: 1,
	min: 30,
	pts,
	orb: 1,
	drb: 4,
	ast: 3,
	stl: 1,
	blk: 0,
	fg: 8,
	fga: 16,
	tp: 0,
	tpa: 2,
	...more,
});
const game = (
	gid: number,
	day: number,
	home: object[],
	away: object[],
	playoffs = false,
) =>
	({
		gid,
		day,
		playoffs,
		season: 2026,
		teams: [
			{ tid: 0, pts: 100, players: home },
			{ tid: 1, pts: 90, players: away },
		],
	}) as any;
const known = (value: number, more: object = {}): any => ({
	value,
	stats: [],
	hgt: 80,
	born: { year: 2004, loc: "Akron, OH" },
	college: "Duke",
	draft: { round: 1, pick: 4, year: 2025 },
	...more,
});

describe("the lead-in's stars", () => {
	test("the best starter, his averages before tonight and their places", () => {
		const tonight = game(
			9,
			5,
			[man(1, 50), man(2, 8), man(3, 40, { gs: 0 })],
			[man(4, 0)],
		);
		const played = [
			game(1, 1, [man(1, 30), man(2, 10)], [man(4, 20)]),
			game(2, 2, [man(1, 20), man(2, 10)], [man(4, 28, { blk: 3 })]),
			tonight,
			game(12, 8, [man(1, 60)], [man(4, 60)]),
		];
		const worth: Record<number, number> = { 1: 60, 2: 50, 3: 90, 4: 70 };
		const [home, away] = starsOf(
			tonight,
			played,
			(pid) => known(worth[pid]!),
			true,
		);
		assert.strictEqual(home?.pid, 1);
		assert.strictEqual(home?.label, "This season");
		assert.deepEqual(home?.rows[0], { label: "Points", v: "25.0", rank: 1 });
		assert.deepEqual(away?.rows[0], { label: "Points", v: "24.0", rank: 2 });
		// (The fourth, what he stands highest in: all three share the field
		// goals' first place, so theirs.)
		assert.strictEqual(home?.rows[3]?.label, "Field goal %");
	});

	test("last season's before his first game; who he is, a rookie", () => {
		const tonight = game(1, 1, [man(1, 50)], [man(4, 20)]);
		const men: Record<number, any> = {
			1: known(60, {
				stats: [
					{
						season: 2025,
						tid: 3,
						playoffs: false,
						gp: 10,
						pts: 214,
						orb: 10,
						drb: 50,
						ast: 71,
						fg: 80,
						fga: 160,
					},
				],
			}),
			4: known(40),
		};
		const [home, away] = starsOf(tonight, [tonight], (pid) => men[pid], true);
		assert.strictEqual(home?.label, "Last season");
		assert.deepEqual(home?.rows, [
			{ label: "Points", v: "21.4" },
			{ label: "Rebounds", v: "6.0" },
			{ label: "Assists", v: "7.1" },
			{ label: "Field goal %", v: "50.0" },
		]);
		assert.isUndefined(away?.label);
		assert.deepEqual(away?.rows, [
			{ label: "Height", v: "6'8\"" },
			{ label: "Age", v: "22" },
			{ label: "College", v: "Duke" },
			{ label: "From", v: "Akron, OH" },
		]);
	});
});

describe("what a star has done lately", () => {
	const g = (pts: number, more: Partial<HisGame> = {}): HisGame => ({
		pts,
		trb: 5,
		ast: 4,
		stl: 1,
		blk: 0,
		fg: 8,
		fga: 16,
		tp: 2,
		tpa: 6,
		opp: 7,
		home: true,
		playoffs: false,
		...more,
	});
	const abbrev = (tid: number) => (tid === 7 ? "MIA" : "BOS");
	const of = (all: HisGame[], sat = 0) => latelyOf(all, sat, 3, abbrev);

	test("his last game, a big one", () => {
		const late = of([g(41, { home: false }), ...Array(6).fill(g(20))])!;
		assert.strictEqual(late.label, "Last game at MIA");
		assert.strictEqual(late.note, "Season high");
		assert.deepEqual(
			late.figs.map((f) => `${f.v} ${f.label}`),
			["41 PTS", "5 REB", "4 AST", "8/16 FG"],
		);
		assert.strictEqual(
			of([g(18, { trb: 11, ast: 12 }), g(20)])!.note,
			"Triple-double",
		);
	});
	test("back after missing games", () => {
		assert.strictEqual(
			of([g(20), g(22)], 9)!.note,
			"Returns after missing 9 games",
		);
	});
	test("a hot few, his games against these, else his last five", () => {
		const cool = Array(10).fill(g(14));
		assert.strictEqual(
			of([...Array(5).fill(g(26)), ...cool])!.label,
			"Last 5 games",
		);
		assert.strictEqual(
			of([g(14), g(19, { opp: 3 }), ...cool])!.label,
			"vs BOS this season",
		);
		assert.strictEqual(of(cool)!.label, "Last 5 games");
		assert.isUndefined(of([g(14), g(12)]));
		assert.isUndefined(of([]));
	});
});
