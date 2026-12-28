import { assert, describe, test } from "vitest";
import {
	leadInCardsOf,
	leadLine,
	type LeadInStoryData,
} from "./leadInCards.ts";

const names = ["Pistons", "Celtics"] as const;
const data = (over: Partial<LeadInStoryData> = {}): LeadInStoryData => ({
	sides: [
		{
			tid: 1,
			place: [6, 5],
			streak: -2,
			recent: [{ opp: "NYK", home: false, pts: [99, 104] }],
			leaders: [{ cat: "pts", pid: 5, name: "Cade Cunningham", v: 26.12 }],
		},
		{
			tid: 2,
			place: [12, 2],
			streak: 4,
			recent: [{ opp: "MIA", home: true, pts: [120, 101] }],
			leaders: [{ cat: "pts", pid: 9, name: "Jayson Tatum", v: 27.4 }],
			out: [{ pid: 11, name: "Al Horford", type: "Sprained Ankle", games: 3 }],
		},
	],
	meetings: [],
	...over,
});

describe("the lead-in's story cards", () => {
	test("those with the most to say first, only those with something to show", () => {
		const cards = leadInCardsOf(data(), names);
		assert.deepEqual(
			cards.map((c) => c.id),
			["facts", "injuries", "leaders", "form"],
		);
		// (A leader of theirs out: before all else. A playoff game: its series.)
		const out = data();
		out.sides[1].out![0]!.pid = 9;
		assert.strictEqual(leadInCardsOf(out, names)[0]!.id, "injuries");
		out.playoffs = true;
		out.playoffSeries = [2, 1];
		const ids = leadInCardsOf(out, names).map((c) => c.id);
		assert.strictEqual(ids[0], "series");
		assert.notInclude(ids, "facts");
		assert.deepEqual(leadInCardsOf(undefined, names), []);
	});

	test("the season series: who leads, each game, all-time with this season's in it", () => {
		const cards = leadInCardsOf(
			data({
				meetings: [
					{ at: "home", pts: [100, 110] },
					{ at: "away", pts: [101, 99] },
					{ at: "home", pts: [95, 120] },
				],
				allTime: [100, 140, 0],
				playoffSeries: [1, 3],
			}),
			names,
		);
		const series = cards.find((c) => c.id === "series")!;
		assert.strictEqual(series.sub, "Celtics lead 2-1");
		assert.deepEqual(series.foot, [
			"All-time: Celtics lead 142-101",
			"Playoff series: Celtics 3-1",
		]);
		assert.strictEqual(series.shape === "compare" && series.rows.length, 3);
		// (No meeting yet: the all-time record alone.)
		const first = leadInCardsOf(data({ allTime: [3, 3, 0] }), names).find(
			(c) => c.id === "series",
		)!;
		assert.strictEqual(first.sub, "First meeting this season");
		assert.deepEqual(first.foot, ["All-time: Tied 3-3"]);
	});

	test("injury report and last games: each side's, with its streak and its home or road record", () => {
		const cards = leadInCardsOf(data(), names);
		const hurt = cards.find((c) => c.id === "injuries")!;
		assert.strictEqual(hurt.shape, "lists");
		if (hurt.shape === "lists") {
			assert.deepEqual(hurt.lists[0], []);
			assert.strictEqual(hurt.lists[1][0]!.sub, "Sprained Ankle · 3 games");
		}
		const form = cards.find((c) => c.id === "form")!;
		assert.deepEqual(form.heads, [
			"Lost 2 · 6-5 on the road",
			"Won 4 · 12-2 at home",
		]);
		assert.strictEqual(form.shape === "lists" && form.lists[0][0]!.mark, "L");
		assert.strictEqual(
			form.shape === "lists" && form.lists[1][0]!.main,
			"vs MIA",
		);
	});

	test("how they come in: a streak, a record far from even, else its last game", () => {
		const facts = leadInCardsOf(data(), names)[0]!;
		assert.deepEqual(facts.shape === "facts" && facts.facts, [
			["Last game: lost to NYK 104-99"],
			["Won 4 straight", "12-2 at home"],
		]);
	});

	test("the table: the two of them in one conference, those round them", () => {
		const standings = [
			{
				name: "Eastern Conference",
				teams: Array.from({ length: 15 }, (_, k) => ({
					tid: 20 + k,
					rank: k + 1,
					region: `City ${k + 1}`,
					name: "Team",
					won: 30 - k,
					lost: 10 + k,
					tied: 0,
					gb: k,
				})),
			},
		];
		const table = (a: number, b: number) => {
			standings[0]!.teams.forEach((t, k) => {
				t.tid = k === a ? 1 : k === b ? 2 : 20 + k;
			});
			const card = leadInCardsOf(data(), names, standings).find(
				(c) => c.id === "standings",
			);
			return card?.shape === "table" ? card.places : undefined;
		};
		assert.deepEqual(
			table(0, 3)!.map((p) => [p.rank, p.side]),
			[
				[1, 0],
				[2, undefined],
				[3, undefined],
				[4, 1],
				[5, undefined],
				[6, undefined],
			],
		);
		const low = table(9, 7)!;
		assert.strictEqual(low.length, 6);
		assert.strictEqual(low.filter((p) => p.side !== undefined).length, 2);
		assert.isDefined(table(14, 13));
		assert.isUndefined(table(0, 12));
	});

	test("who leads, in words", () => {
		assert.strictEqual(leadLine(names, 2, 1), "Pistons lead 2-1");
		assert.strictEqual(leadLine(names, 0, 2), "Celtics lead 2-0");
		assert.strictEqual(leadLine(names, 1, 1, 1), "Tied 1-1-1");
	});
});
