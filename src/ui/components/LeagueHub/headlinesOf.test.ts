import { assert, describe, test } from "vitest";
import type { HubNews } from "../../../worker/util/leagueNews.ts";
import { headlinesOf, NUM_HEADLINES } from "./headlinesOf.ts";

const game = (gid: number, plain?: true) => ({
	home: { tid: gid * 10, pts: 100, record: "1-0" },
	away: { tid: gid * 10 + 1, pts: 90, record: "0-1" },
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
const keys = (items: HubNews[]) => items.map((x) => x.key);

describe("ui/components/LeagueHub/headlinesOf", () => {
	test("the league's news, biggest first, as many as fit", () => {
		assert.deepStrictEqual(
			keys(
				headlinesOf({
					stories: [game(1)],
					previews: [game(2)],
					news: Array.from({ length: 15 }, (_, i) => news(`n${i}`, i)),
				}),
			),
			Array.from({ length: NUM_HEADLINES }, (_, i) => `n${14 - i}`),
		);
	});

	test("a team's streak is told by its game's own headline", () => {
		assert.deepStrictEqual(
			keys(
				headlinesOf({
					stories: [game(1)],
					previews: [game(2), game(3, true)],
					news: [
						news("final", 9, { kind: "streak", tids: [10] }),
						news("toCome", 8, { kind: "standings", tids: [21] }),
						// (Its card has no headline.)
						news("plain", 7, { kind: "streak", tids: [30] }),
						news("off", 6, { kind: "streak", tids: [500] }),
						news("trade", 5, { tids: [10] }),
					],
				}),
			),
			["plain", "off", "trade"],
		);
	});
});
