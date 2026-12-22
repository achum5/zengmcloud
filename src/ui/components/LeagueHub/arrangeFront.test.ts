import { assert, describe, test } from "vitest";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import { arrangeFront, NUM_HEADLINES, type FrontItem } from "./arrangeFront.ts";

const story = (gid: number, weight: number): HubStory => ({
	gid,
	kind: "close",
	headline: `Story ${gid}`,
	weight,
	home: { tid: gid * 10, pts: 100 },
	away: { tid: gid * 10 + 1, pts: 90 },
	winnerTid: gid * 10,
	overtimes: 0,
	comeback: 0,
});
const preview = (gid: number, weight: number, plain?: true): HubPreview => ({
	gid,
	headline: `Preview ${gid}`,
	weight,
	home: { tid: gid * 10, record: "1-0" },
	away: { tid: gid * 10 + 1, record: "0-1" },
	...(plain ? { plain } : {}),
});
const news = (
	key: string,
	weight: number,
	extra: Partial<HubNews> = {},
): HubNews => ({
	key,
	kind: "trade",
	headline: key,
	weight,
	tids: [900],
	link: { type: "standings" },
	...extra,
});
const keys = (items: (FrontItem | undefined)[]) => items.map((x) => x?.key);
const range = (from: number, n: number) =>
	Array.from({ length: n }, (_, i) => from + i);

describe("ui/components/LeagueHub/arrangeFront", () => {
	test("what has happened leads, whatever is to come", () => {
		const { lead, leadGid } = arrangeFront({
			stories: [story(1, 5), story(2, 20)],
			previews: [preview(3, 90), preview(4, 10)],
			news: [],
		});
		assert.strictEqual(lead?.key, "story2");
		assert.strictEqual(leadGid, 2);
	});

	test("the night's other games are left to their cards", () => {
		const { headlines } = arrangeFront({
			stories: range(1, 5).map((gid) => story(gid, gid)),
			previews: range(6, 5).map((gid) => preview(gid, gid)),
			news: [],
		});
		assert.deepStrictEqual(headlines, []);
	});

	test("before the first final nothing leads, however big the news", () => {
		const { lead, headlines } = arrangeFront({
			stories: [],
			previews: [preview(1, 90), preview(2, 40)],
			news: [
				news("small", 10),
				news("big", 80, { man: { pid: 1, name: "A B", tid: 900 } }),
			],
		});
		assert.isUndefined(lead);
		assert.deepStrictEqual(keys(headlines), ["big", "small"]);
	});

	test("nothing is told twice", () => {
		const { lead, headlines } = arrangeFront({
			stories: range(1, 4).map((gid) => story(gid, gid)),
			previews: range(5, 6).map((gid) => preview(gid, gid)),
			news: [
				news("streakIn", 20, { kind: "streak", tids: [10] }),
				news("streakOut", 20, { kind: "streak", tids: [500] }),
				...range(1, 15).map((i) => news(`n${i}`, i)),
			],
		});
		const all = keys([lead, ...headlines]);
		assert.strictEqual(new Set(all).size, all.length);
		assert.notInclude(all, "streakIn");
		assert.include(all, "streakOut");
		assert.strictEqual(headlines.length, NUM_HEADLINES);
	});

	test("a day with no games at all still leads with its news", () => {
		const { lead, leadGid } = arrangeFront({
			stories: [],
			previews: [],
			news: [news("a", 5), news("b", 9)],
			noGames: true,
		});
		assert.strictEqual(lead?.key, "b");
		assert.isUndefined(leadGid);
	});
});
