import { assert, test } from "vitest";
import {
	collegeBugText,
	collegeRegionNames,
	collegeRoundName,
	confTourneyName,
	nationalTabNames,
} from "./collegeTourneyNames.ts";

test("the game's own round names, and a file's over them", () => {
	assert.strictEqual(
		collegeRoundName("ncaa", 0, 7, undefined),
		"National Championship",
	);
	assert.strictEqual(
		collegeRoundName("ncaa", 6, 7, undefined),
		"Opening Round",
	);
	assert.strictEqual(
		collegeRoundName("confTourney", 2, 5, undefined),
		"Quarterfinal",
	);
	assert.strictEqual(
		collegeRoundName("confTourney", 3, 5, undefined),
		"Second Round",
	);
	assert.strictEqual(
		collegeRoundName("confTourney", 4, 5, undefined),
		"First Round",
	);
	const names = {
		rounds: {
			national: [
				"National Championship",
				"Final Four",
				"Elite Eight",
				"Sweet 16",
			],
			conf: ["Championship", "Semifinals"],
		},
		bugRounds: { national: ["", "", "", "", "2nd Round"] },
	};
	assert.strictEqual(collegeRoundName("ncaa", 3, 7, names), "Sweet 16");
	// (Past the file's list: the game's own.)
	assert.strictEqual(collegeRoundName("ncaa", 4, 7, names), "Second Round");
	assert.strictEqual(
		collegeRoundName("ncaa", 4, 7, names, { bug: true }),
		"2nd Round",
	);
	assert.strictEqual(
		collegeRoundName("ncaa", 3, 7, names, { bug: true }),
		"Sweet 16",
	);
	assert.strictEqual(
		collegeRoundName("confTourney", 1, 4, names),
		"Semifinals",
	);
	assert.deepEqual(nationalTabNames(names), {
		opening: "Opening Round",
		semifinals: "Final Four",
	});
	assert.deepEqual(nationalTabNames(undefined), {
		opening: "Opening Round",
		semifinals: "Semifinals",
	});
});

test("regions, conference tournaments, the bug's line", () => {
	assert.deepEqual(collegeRegionNames(undefined), [
		"East",
		"West",
		"South",
		"Midwest",
	]);
	assert.deepEqual(collegeRegionNames({ regions: ["A", "B"] }), [
		"East",
		"West",
		"South",
		"Midwest",
	]);
	assert.strictEqual(
		confTourneyName({ name: "Magnolia" }),
		"Magnolia Tournament",
	);
	assert.strictEqual(
		confTourneyName({ name: "Southeastern", tourney: "SEC Tournament" }),
		"SEC Tournament",
	);
	assert.strictEqual(
		collegeBugText(undefined, {
			name: "Big Ten Tournament",
			round: "Quarterfinals",
		}),
		"Big Ten Tournament · Quarterfinals",
	);
	assert.strictEqual(
		collegeBugText("NCAA {region} · {round}", {
			name: "NCAA Tournament",
			region: "East",
			round: "2nd Round",
		}),
		"NCAA East · 2nd Round",
	);
	// No region (the last two rounds): nothing left hanging.
	assert.strictEqual(
		collegeBugText("NCAA {region} · {round}", {
			name: "NCAA Tournament",
			round: "Final Four",
		}),
		"NCAA · Final Four",
	);
	assert.strictEqual(
		collegeBugText("{region} · {round}", { name: "X", round: "Final Four" }),
		"Final Four",
	);
});
