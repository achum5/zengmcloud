import { assert, describe, test } from "vitest";
import { tells } from "../../common/newsTold.ts";
import {
	dealNews,
	injuryNews,
	raceNews,
	signingNews,
	timeOut,
	type HubNews,
	type NewsPerson,
} from "./leagueNews.ts";
import { fameScaleOf, onceA } from "./newsFame.ts";
import { pickHeadlines } from "./topNews.ts";

const person = (pid: number, extra: Partial<NewsPerson> = {}): NewsPerson => ({
	pid,
	name: `Man ${pid}`,
	value: 60,
	fame: 20,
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
		const news = dealNews({
			eid: 7,
			sides: [
				{
					tid: 1,
					team: "Riots",
					players: [
						{ ...person(1, { name: "Jack Connor", fame: 30 }), fromTid: 2 },
					],
					picks: 0,
				},
				{
					tid: 2,
					team: "Lowriders",
					players: [
						{ ...person(2, { name: "Tyler Johnson", fame: 8 }), fromTid: 1 },
					],
					picks: 1,
				},
			],
		});
		assert.strictEqual(
			news!.headline,
			"Riots get Jack Connor from Lowriders for Tyler Johnson",
		);
		assert.strictEqual(news!.man?.tid, 1);
		assert.deepStrictEqual(news!.link, { type: "trade", eid: 7 });
	});

	test("a signing says who he was", () => {
		const signing = { eid: 1, tid: 1, team: "Riots", extension: false };
		assert.strictEqual(
			signingNews({ ...signing, man: person(1, { once: "former MVP" }) })
				.headline,
			"Riots sign former MVP Man 1",
		);
		assert.strictEqual(
			signingNews({ ...signing, man: person(1) }).headline,
			"Riots sign Man 1",
		);
	});

	test("a game or two out is no news, and longer is more", () => {
		const hurt = (games: number) =>
			injuryNews({
				...person(1),
				tid: 1,
				team: "Riots",
				type: "Sore Knee",
				out: "a while",
				games,
			});
		assert.isUndefined(hurt(2));
		assert.isBelow(hurt(3)!.weight, hurt(30)!.weight);
	});

	test("a race is told by its favorite, and weighs what he's sure of", () => {
		const race = {
			name: "MVP",
			leader: { pid: 9, name: "A B", tid: 9 },
			sure: 0.3,
			main: true,
		};
		assert.strictEqual(raceNews(race).headline, "A B emerges as MVP favorite");
		assert.strictEqual(
			raceNews({ ...race, from: "C D" }).headline,
			"A B passes C D as MVP favorite",
		);
		assert.isBelow(
			raceNews(race).weight,
			raceNews({ ...race, sure: 0.6 }).weight,
		);
	});

	test("what a game's own headline told", () => {
		assert.isTrue(tells("Riots win ninth straight", { topic: "streak" }));
		assert.isFalse(tells("Riots rout Lowriders", { topic: "streak" }));
		assert.isFalse(tells("Riots win ninth straight", {}));
	});
});

describe("worker/util/newsFame", () => {
	const league = (best: number) =>
		Array.from({ length: 450 }, (_, i) => best - i * 0.1);

	test("it's his place in the league, whatever its ratings", () => {
		for (const best of [75, 95, 55]) {
			const scale = fameScaleOf(league(best), 30);
			assert.closeTo(scale(best), 54, 1e-9);
			assert.closeTo(scale(best - 2.9), 27, 1e-9);
			assert.strictEqual(scale(best - 40), 0);
			assert.isAbove(scale(best - 5), scale(best - 12));
		}
	});

	test("what he won is told once his name isn't enough", () => {
		const p = {
			awards: [{ season: 2020, type: "All-Star" }],
		} as Parameters<typeof onceA>[0];
		assert.strictEqual(onceA(p, 5, 2026)?.once, "former All-Star");
		assert.isUndefined(onceA(p, 40, 2026));
		assert.isUndefined(onceA(p, 5, 2020));
	});
});

describe("worker/util/topNews pickHeadlines", () => {
	const story = (n: number, extra: Partial<HubNews> = {}): HubNews => ({
		key: `${n}`,
		kind: "trade",
		headline: `Story ${n}`,
		weight: 40,
		tids: [n],
		link: { type: "standings" },
		...extra,
	});

	test("no kind, team or man takes up the list", () => {
		const trades = [1, 2, 3, 4, 5].map((n) => story(n));
		assert.strictEqual(pickHeadlines(trades, 9).length, 3);
		const man = { pid: 1, name: "A B", tid: 1 };
		assert.deepStrictEqual(
			pickHeadlines(
				[
					story(1, { man, weight: 50 }),
					story(2, { man, kind: "injury" }),
					story(3, { kind: "race", tids: [1], weight: 45 }),
					story(4, { kind: "draft", weight: 42 }),
				],
				9,
			).map((x) => x.key),
			["1", "4", "3"],
		);
	});

	test("a quiet stretch has fewer, not lesser ones", () => {
		assert.deepStrictEqual(pickHeadlines([story(1, { weight: 12 })], 9), []);
	});
});
