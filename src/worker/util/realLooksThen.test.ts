import { assert, describe, test } from "vitest";
import type { Team } from "../../common/types.ts";
import { teamLookThen } from "./realLooksThen.ts";

const team = {
	tid: 0,
	abbrev: "BOS",
	region: "Boston",
	name: "Testers",
	colors: ["#0b7a4b", "#ffffff", "#000000"],
	jerseySkins: { home: "today home", away: "today away" },
	gear: { shoe: "#ffffff" },
} as unknown as Team;
const rowOf = (season: number, jerseySkins?: { home: string; away: string }) =>
	({
		season,
		abbrev: "BOS",
		region: "Boston",
		name: "Testers",
		colors: team.colors,
		...(jerseySkins ? { realLooks: { jerseySkins } } : {}),
	}) as any;
const then = { home: "then home", away: "then away" };
const lookIn = (season: number, rows: any[]) =>
	teamLookThen({
		team,
		row: rows.find((r) => r.season === season),
		rows,
		season,
		currentSeason: 2026,
	});

describe("what a team wears in a season, in its games and its cutscenes", () => {
	test("this season: today's uniforms and gear", () => {
		const look = lookIn(2026, [rowOf(2025, then), rowOf(2026)]);
		assert.deepStrictEqual(look.jerseySkins, team.jerseySkins);
		assert.strictEqual(look.gear, team.gear);
	});
	test("a past season: what it wore then, no gear of today's", () => {
		const look = lookIn(2024, [rowOf(2024), rowOf(2025, then), rowOf(2026)]);
		assert.deepStrictEqual(look.jerseySkins, then);
		assert.isUndefined(look.gear);
	});
	test("a past season with nothing kept since: today's uniforms", () => {
		const look = lookIn(2024, [rowOf(2024), rowOf(2026)]);
		assert.deepStrictEqual(look.jerseySkins, team.jerseySkins);
	});
});
