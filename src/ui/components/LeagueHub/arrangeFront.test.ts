import { assert, describe, test } from "vitest";
import type { HubPreview } from "../../../worker/util/gamePreviews.ts";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import type { HubStory } from "../../../worker/views/dailyScheduleHub.ts";
import {
	arrangeFront,
	NUM_HEADLINES,
	NUM_SECONDS,
	type FrontItem,
} from "./arrangeFront.ts";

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
		const { seconds, headlines } = arrangeFront({
			stories: range(1, 5).map((gid) => story(gid, gid)),
			previews: range(6, 5).map((gid) => preview(gid, gid)),
			news: [],
		});
		assert.deepStrictEqual([...seconds, ...headlines], []);
	});

	test("before the first final, last night's lead", () => {
		const { lead, leadGid, seconds, headlines } = arrangeFront({
			stories: [],
			previews: [preview(1, 50), preview(2, 40)],
			news: [],
			last: range(5, 5).map((gid) => story(gid, 100 - gid)),
		});
		assert.strictEqual(lead?.key, "last5");
		assert.isUndefined(leadGid);
		assert.deepStrictEqual(keys(seconds), ["last6", "last7", "last8"]);
		assert.deepStrictEqual(keys(headlines), ["last9"]);
	});

	test("under a live game, last night's are the smaller ones", () => {
		const { lead, seconds } = arrangeFront({
			stories: [],
			previews: [preview(1, 50)],
			news: [],
			last: range(5, 5).map((gid) => story(gid, 100 - gid)),
			live: true,
		});
		assert.isUndefined(lead);
		assert.deepStrictEqual(keys(seconds), ["last5", "last6", "last7"]);
	});

	test("a game to come is only on its card", () => {
		const { lead, seconds, headlines } = arrangeFront({
			stories: [],
			previews: [preview(1, 90), preview(2, 40)],
			news: [news("small", 10)],
		});
		assert.isUndefined(lead);
		assert.deepStrictEqual(seconds, []);
		assert.deepStrictEqual(keys(headlines), ["small"]);
	});

	test("a last night's game that leads is no card's", () => {
		const { lead, leadGid } = arrangeFront({
			stories: [],
			previews: [],
			news: [],
			last: [story(5, 60)],
		});
		assert.strictEqual(lead?.key, "last5");
		assert.isUndefined(leadGid);
	});

	test("big news takes a picture before last night's games", () => {
		const man = { pid: 1, name: "A B", tid: 900 };
		const { seconds, headlines } = arrangeFront({
			stories: [],
			previews: [preview(1, 50)],
			news: [
				news("big", 60, { man }),
				news("small", 10, { man }),
				news("noMan", 70),
			],
			last: range(5, 4).map((gid) => story(gid, 30 - gid)),
			live: true,
		});
		assert.strictEqual(seconds.length, NUM_SECONDS);
		assert.deepStrictEqual(keys(seconds), ["big", "last5", "last6"]);
		assert.deepStrictEqual(keys(headlines), [
			"noMan",
			"last7",
			"last8",
			"small",
		]);
	});

	test("nothing is told twice", () => {
		const { lead, seconds, headlines } = arrangeFront({
			stories: range(1, 4).map((gid) => story(gid, gid)),
			previews: range(5, 6).map((gid) => preview(gid, gid)),
			news: [
				news("streakIn", 20, { kind: "streak", tids: [10] }),
				news("streakOut", 20, { kind: "streak", tids: [500] }),
				...range(1, 15).map((i) => news(`n${i}`, i)),
			],
		});
		const all = keys([lead, ...seconds, ...headlines]);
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
		});
		assert.strictEqual(lead?.key, "b");
		assert.isUndefined(leadGid);
	});
});
