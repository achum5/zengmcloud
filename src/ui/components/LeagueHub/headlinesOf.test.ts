import { assert, describe, test } from "vitest";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import { headlinesOf, NUM_HEADLINES } from "./headlinesOf.ts";

const game = (gid: number, headline = "Riots beat Lowriders") => ({
	headline,
	home: { tid: gid * 10, pts: 100, record: "1-0" },
	away: { tid: gid * 10 + 1, pts: 90, record: "0-1" },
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
const keys = (items: HubNews[]) => items.map((x) => x.key);

describe("ui/components/LeagueHub/headlinesOf", () => {
	test("the league's news in order, as many as fit", () => {
		assert.deepStrictEqual(
			keys(
				headlinesOf({
					stories: [game(1)],
					previews: [game(2)],
					news: Array.from({ length: 15 }, (_, i) => news(`n${i}`, 40 - i)),
				}),
			),
			Array.from({ length: NUM_HEADLINES }, (_, i) => `n${i}`),
		);
	});

	test("what a game's own card says is told there", () => {
		const streak = { kind: "streak", topic: "streak" } as const;
		assert.deepStrictEqual(
			keys(
				headlinesOf({
					stories: [game(1, "Riots win ninth straight")],
					previews: [
						{ ...game(2), also: ["Riots are atop the East"] },
						game(3),
					],
					news: [
						news("final", 9, { ...streak, tids: [10] }),
						news("toCome", 8, { topic: "first", tids: [21] }),
						// (Its card tells something else.)
						news("else", 7, { ...streak, tids: [30] }),
						news("off", 6, { ...streak, tids: [500] }),
						news("trade", 5, { tids: [10] }),
						news("series", 4, { topic: "series", tids: [30, 31] }),
						// (Its winner's next one.)
						news("last series", 3, { topic: "series", tids: [30, 40] }),
					],
				}),
			),
			["else", "off", "trade", "last series"],
		);
	});
});
