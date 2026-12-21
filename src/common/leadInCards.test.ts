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
			tape: {
				gp: 20,
				pts: 112.44,
				opp: 110,
				trb: 44,
				ast: 25,
				fgPct: 46.2,
				tpPct: 35,
				ranks: { pts: 14, opp: 9 },
			},
			place: [6, 5],
			streak: -2,
			recent: [{ opp: "NYK", home: false, pts: [99, 104] }],
			leaders: [{ cat: "pts", pid: 5, name: "Cade Cunningham", v: 26.12 }],
		},
		{
			tid: 2,
			tape: {
				gp: 21,
				pts: 118.2,
				opp: 106.5,
				trb: 46,
				ast: 25,
				fgPct: 48,
				tpPct: 38.4,
				ranks: { pts: 3, opp: 2 },
			},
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
	test("in their order, only those with something to show", () => {
		const cards = leadInCardsOf(data(), names);
		assert.deepEqual(
			cards.map((c) => c.id),
			["tape", "injuries", "leaders", "form"],
		);
		assert.deepEqual(leadInCardsOf(undefined, names), []);
	});

	test("tale of the tape: the one ahead lit (fewest allowed), its place, the share", () => {
		const tape = leadInCardsOf(data(), names)[0]!;
		assert.strictEqual(tape.shape, "compare");
		if (tape.shape !== "compare") {
			return;
		}
		const pts = tape.rows.find((r) => r.label === "Points")!;
		assert.deepEqual(pts.v, ["112.4", "118.2"]);
		assert.deepEqual(pts.note, ["14th", "3rd"]);
		assert.strictEqual(pts.edge, 1);
		const opp = tape.rows.find((r) => r.label === "Allowed")!;
		assert.strictEqual(opp.edge, 1);
		assert.isAbove(opp.share![1], opp.share![0]);
		// (Even, as shown: nobody ahead.)
		assert.isUndefined(tape.rows.find((r) => r.label === "Assists")!.edge);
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

	test("who leads, in words", () => {
		assert.strictEqual(leadLine(names, 2, 1), "Pistons lead 2-1");
		assert.strictEqual(leadLine(names, 0, 2), "Celtics lead 2-0");
		assert.strictEqual(leadLine(names, 1, 1, 1), "Tied 1-1-1");
	});
});
