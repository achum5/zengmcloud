import { assert, describe, test } from "vitest";
import {
	leagueNews,
	timeOut,
	type NewsDeal,
	type NewsInjury,
} from "./leagueNews.ts";

const none = { deals: [], signings: [], injuries: [], races: [], confs: [] };

const deal = (eid: number, extra: Partial<NewsDeal> = {}): NewsDeal => ({
	eid,
	age: 0,
	sides: [
		{
			tid: 1,
			team: "Riots",
			players: [{ pid: 1, name: "Jack Connor", value: 60 }],
			picks: 0,
		},
		{
			tid: 2,
			team: "Lowriders",
			players: [{ pid: 2, name: "Tyler Johnson", value: 50 }],
			picks: 1,
		},
	],
	...extra,
});

const hurt = (pid: number, extra: Partial<NewsInjury> = {}): NewsInjury => ({
	pid,
	name: `Man ${pid}`,
	tid: pid,
	team: `Team ${pid}`,
	value: 60,
	type: "Sore Knee",
	out: "a week",
	games: 4,
	tonight: false,
	...extra,
});

describe("worker/util/leagueNews", () => {
	test("how long he's out", () => {
		assert.deepStrictEqual([3, 7, 9, 28, 74, 80, 330].map(timeOut), [
			"3 days",
			"a week",
			"a week",
			"4 weeks",
			"11 weeks",
			"3 months",
			"11 months",
		]);
	});

	test("a trade is told by the side that got its best man", () => {
		const [news] = leagueNews({ ...none, deals: [deal(7)] });
		assert.strictEqual(
			news!.headline,
			"Riots get Jack Connor from Lowriders for Tyler Johnson",
		);
		assert.strictEqual(news!.man?.tid, 1);
		assert.deepStrictEqual(news!.link, { type: "trade", eid: 7 });
	});

	test("a bigger name and a fresher deal rank higher", () => {
		const big = deal(1);
		big.sides[0].players[0]!.value = 75;
		const news = leagueNews({
			...none,
			deals: [deal(3, { age: 2 }), deal(2), big],
		});
		assert.deepStrictEqual(
			news.map((x) => x.key),
			["trade1", "trade2", "trade3"],
		);
	});

	test("a game or two out is no news, and no kind fills the list", () => {
		assert.strictEqual(
			leagueNews({ ...none, injuries: [hurt(1, { games: 2 })] }).length,
			0,
		);
		const news = leagueNews({
			...none,
			injuries: [1, 2, 3, 4, 5].map((pid) => hurt(pid)),
			races: [{ name: "MVP", leader: { pid: 9, name: "A B", tid: 9 } }],
		});
		assert.strictEqual(news.filter((x) => x.kind === "injury").length, 3);
		assert.strictEqual(news.filter((x) => x.kind === "race").length, 1);
	});

	test("first place is news once it changes hands", () => {
		const team = { tid: 1, team: "Riots", won: 9, lost: 3, rank: 1 };
		const of = (rankBefore: number) =>
			leagueNews({
				...none,
				confs: [{ name: "East", teams: [{ ...team, rankBefore }] }],
			}).map((x) => x.headline);
		assert.deepStrictEqual(of(1), []);
		assert.deepStrictEqual(of(2), ["Riots move into first in the East"]);
	});
});
