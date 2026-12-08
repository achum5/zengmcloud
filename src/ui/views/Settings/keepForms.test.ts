import { assert, test } from "vitest";
import type { SaveOldBoxScores } from "../../../common/types.ts";
import {
	boxScoresFormOf,
	replaySeasonsOf,
	replaySeasonsTextOf,
	saveOldBoxScoresOf,
} from "./keepForms.ts";

test("Save Old Box Scores round-trips through the form", () => {
	const value = {
		pastSeasons: 2,
		pastSeasonsType: "all",
		note: "all",
	} as const;
	assert.deepEqual(
		JSON.stringify(saveOldBoxScoresOf(boxScoresFormOf(value))),
		JSON.stringify(value),
	);

	const custom: SaveOldBoxScores = {
		pastSeasons: "all",
		pastSeasonsType: "all",
		playoffs: "your",
		tids: [-1, 4],
		seasons: { playoffs: 3, "4": 5 },
	};
	assert.deepEqual(saveOldBoxScoresOf(boxScoresFormOf(custom)), custom);
});

test("BBGM's past seasons for your team is the Your team's games row", () => {
	const form = boxScoresFormOf({ pastSeasons: 3, pastSeasonsType: "your" });
	assert.deepEqual(form.picks, { "-1": "all" });
	assert.deepEqual(saveOldBoxScoresOf(form), {
		pastSeasons: "all",
		tids: [-1],
		seasons: { "-1": 3 },
	});
});

test("seasons: blank for all, whole numbers only", () => {
	assert.throws(() =>
		saveOldBoxScoresOf({ picks: { note: "all" }, seasons: { note: "x" } }),
	);
	assert.deepEqual(
		replaySeasonsOf(JSON.stringify({ "3": "4", "5": "", "-2": " 1 " })),
		{ "3": 4, "-2": 1 },
	);
	assert.equal(replaySeasonsTextOf({ "3": 4 }), '{"3":"4"}');
	assert.throws(() => replaySeasonsOf(JSON.stringify({ "3": "-1" })));
});

test("top prospects' games: how many, and only when checked", () => {
	const form = boxScoresFormOf({
		pastSeasons: 2,
		pastSeasonsType: "all",
		topProspects: 25,
		seasons: { topProspects: 4 },
	});
	assert.equal(form.picks.topProspects, "all");
	assert.equal(form.topProspects, "25");
	assert.deepEqual(saveOldBoxScoresOf(form), {
		pastSeasons: 2,
		pastSeasonsType: "all",
		topProspects: 25,
		seasons: { topProspects: 4 },
	});
	assert.equal(boxScoresFormOf({ pastSeasons: 2 }).topProspects, "10");
	assert.throws(() => saveOldBoxScoresOf({ ...form, topProspects: "0" }));
});
