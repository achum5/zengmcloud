import { assert, describe, test } from "vitest";
import type { CollegePlayoffSeries } from "../../common/collegePlayoffSeries.ts";
import { matchupWon, runNews, titleNews, titleOfAward } from "./tourneyNews.ts";

const NAMES = ["Duke", "Kansas", "Yale"];
const clubOf = (tid: number) => ({ tid, name: NAMES[tid]!, college: true });
const team = (tid: number, seed: number, won: number, pts: number) => ({
	tid,
	cid: 0,
	seed,
	won,
	pts,
});
const matchup = (w: [number, number], l: [number, number]) => ({
	home: team(l[0], l[1], 0, 70),
	away: team(w[0], w[1], 1, 78),
	gids: [5],
});
const rowOf = (
	kind: "event" | "ncaa",
	name: string,
	rounds: number,
	last: ReturnType<typeof matchup>,
) =>
	({
		season: 1_020_260_000 + (kind === "ncaa" ? 0 : 1000),
		series: [...Array.from({ length: rounds - 1 }, () => []), [last]],
		college: { season: 2026, kind, name, champion: 0 },
	}) as unknown as CollegePlayoffSeries;

describe("worker/util/tourneyNews", () => {
	test("a tournament's MVP is told as who won it, as big as the winner is", () => {
		const row = rowOf("event", "Maui Invitational", 3, matchup([0, 1], [1, 2]));
		assert.strictEqual(titleOfAward([row], "Maui Invitational MVP"), row);
		assert.isUndefined(titleOfAward([row], "Battle 4 Atlantis MVP"));
		const mvp = { pid: 7, name: "Al Day", tid: 0 };
		const ranked = titleNews({ row, clubOf, mvp, rank: 3 })!;
		assert.strictEqual(ranked.headline, "No. 3 Duke wins Maui Invitational");
		assert.strictEqual(ranked.detail, "Beat Kansas 78-70, Al Day MVP");
		const nobody = titleNews({ row, clubOf, mvp })!;
		assert.strictEqual(nobody.headline, "Duke wins Maui Invitational");
		assert.isBelow(nobody.weight, 19);
		assert.isAbove(ranked.weight, 25);
	});

	test("the national tournament's upsets, and who is in its last rounds", () => {
		const said = (round: number, w: [number, number], l: [number, number]) => {
			const m = matchup(w, l);
			return runNews({
				row: rowOf("ncaa", "National Tournament", 7, m),
				game: { ...matchupWon(m)!, round },
				clubOf,
				names: { rounds: { national: ["Title Game", "Final Four"] } },
			})?.headline;
		};
		assert.isUndefined(said(1, [0, 1], [1, 16]));
		assert.isUndefined(said(1, [0, 9], [1, 8]));
		assert.strictEqual(
			said(1, [2, 12], [1, 5]),
			"No. 12 Yale upsets No. 5 Kansas",
		);
		assert.strictEqual(
			said(2, [2, 12], [1, 4]),
			"No. 12 Yale upsets No. 4 Kansas, reaches Regional Semifinal",
		);
		assert.strictEqual(
			said(4, [0, 1], [1, 2]),
			"Duke beats Kansas, reaches Final Four",
		);
		assert.isUndefined(said(6, [0, 1], [1, 2]));
	});
});
