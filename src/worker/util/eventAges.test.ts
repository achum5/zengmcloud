import { assert, describe, test } from "vitest";
import { eventAges, type NewsNight } from "./eventAges.ts";

const nights = (...list: NewsNight[]) =>
	new Map(list.map((night, gid) => [gid, night]));
const ages = (...args: Parameters<typeof eventAges>) =>
	Object.fromEntries(eventAges(...args));

describe("worker/util/eventAges", () => {
	test("a preseason move is as old as the season, however few came after", () => {
		const played = nights(
			{ day: 1, date: "2027-10-19" },
			{ day: 70, date: "2027-12-27" },
		);
		const now = { day: 71, date: "2027-12-28" };
		assert.deepStrictEqual(
			ages(
				[{ eid: 1 }, { eid: 2, date: "2027-12-26" }, { eid: 3 }],
				played,
				now,
			),
			// (3: logged with no date after the last that has one.)
			{ 1: 70, 2: 2 },
		);
		assert.deepStrictEqual(ages([{ eid: 1 }], played, now), { 1: 70 });
		// Opening night's page: it's still news.
		assert.deepStrictEqual(
			ages([{ eid: 1 }], new Map(), { day: 1, date: "2027-10-19" }),
			{ 1: 0 },
		);
	});

	test("with only numbered days, by the games mentioned before it", () => {
		const text = (gid: number) =>
			`<a href="/l/1/game_log/BOS_0/2027/${gid}">won</a>`;
		assert.deepStrictEqual(
			ages(
				[
					{ eid: 1 },
					{ eid: 2, text: text(0) },
					{ eid: 3 },
					{ eid: 4, text: text(2) },
					{ eid: 5 },
				],
				nights({ day: 1 }, { day: 5 }, { day: 40 }),
				{ day: 41 },
			),
			{ 1: 40, 2: 40, 3: 40, 4: 1, 5: 1 },
		);
	});
});
