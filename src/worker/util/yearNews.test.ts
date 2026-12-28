import { assert, describe, test } from "vitest";
import type { HubNews } from "./leagueNews.ts";
import { biggest, stillNews, yearWeight } from "./yearNews.ts";

const story = (
	x: Partial<HubNews> & Pick<HubNews, "key" | "kind">,
): HubNews => ({
	headline: x.key,
	weight: 40,
	tids: [],
	link: { type: "standings" },
	...x,
});
const trade = story({ key: "trade", kind: "trade" });
const comeback = story({ key: "return", kind: "return" });

describe("worker/util/yearNews", () => {
	test("a trade is as big in April as the day it was made, a return is not", () => {
		assert.strictEqual(yearWeight(trade, 0, 0.1), 40);
		assert.strictEqual(yearWeight(trade, 120, 0.9), 40);
		assert.isAbove(yearWeight(comeback, 0, 0.1), 35);
		assert.isBelow(yearWeight(comeback, 120, 0.9), 15);
	});

	test("the later in the season, the less being new counts for", () => {
		const early = yearWeight(comeback, 0, 0.1);
		const late = yearWeight(comeback, 0, 0.9);
		assert.isAbove(early, late);
	});

	test("only the newest favorite in a race is news, and none once it's won", () => {
		const races = [
			story({ key: "race-mvp-1-60", kind: "race" }),
			trade,
			story({ key: "race-mvp-1-20", kind: "race" }),
		];
		assert.deepEqual(
			stillNews(races, false).map((x) => x.key),
			["race-mvp-1-60", "trade"],
		);
		assert.deepEqual(
			stillNews(races, true).map((x) => x.key),
			["trade"],
		);
	});

	test("no one team takes up the list, and small news is left out", () => {
		const list = biggest(
			[
				...[50, 49, 48].map((weight, i) =>
					story({ key: `a${i}`, kind: "trade", weight, tids: [1] }),
				),
				story({ key: "b", kind: "injury", weight: 42, tids: [2] }),
				story({ key: "small", kind: "signing", weight: 10, tids: [3] }),
			],
			4,
		);
		assert.deepEqual(
			list.map((x) => x.key),
			["a0", "b", "a1", "a2"],
		);
	});
});
