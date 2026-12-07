import { assert, test } from "vitest";
import {
	collegeTourneyIdOfRow,
	collegeTourneyPageOfRow,
	collegeTourneyUrlParts,
	parseCollegeTourneyPage,
	type CollegePlayoffSeries,
} from "./collegePlayoffSeries.ts";
import {
	collegeBugText,
	collegeRegionNames,
	collegeRoundName,
	confTourneyName,
	nationalTabNames,
	tourneyGameInRow,
	tourneyGameLine,
	tourneyGamesOfRows,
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

test("a tournament game: its tournament, region, round and seeds, by gid", () => {
	const row: CollegePlayoffSeries = {
		season: 1_000_000_000 + 2027 * 10_000,
		currentRound: 1,
		series: [
			// Round 0: four places of the East (two through, an opening game),
			// then the rest of the bracket's.
			[
				{ home: { tid: 1001, cid: 0, seed: 1, won: 0 } },
				{
					home: { tid: 1016, cid: 0, seed: 16, won: 0 },
					away: { tid: 1017, cid: 0, seed: 16, won: 0 },
					gids: [500],
				},
				...Array.from({ length: 62 }, (_, i) => ({
					home: { tid: 2000 + i, cid: 0, seed: 1, won: 0 },
				})),
			],
			[
				{
					home: { tid: 1001, cid: 0, seed: 1, won: 0 },
					away: { tid: -1, cid: -1, seed: 16, won: 0, pendingPlayIn: true },
					gids: [600],
				},
			],
			[],
			[],
			[],
			[],
			[],
		],
		college: {
			season: 2027,
			kind: "ncaa" as const,
			name: "NCAA Tournament",
			regions: ["East", "West", "South", "Midwest"],
		},
	};
	const games = tourneyGamesOfRows([row], undefined);
	const opening = games.get(500)!;
	assert.strictEqual(
		tourneyGameLine(opening),
		"NCAA Tournament · East · Opening Round",
	);
	assert.deepEqual(opening.seeds, { 1016: 16, 1017: 16 });
	// (The opponent still to be decided has no seed yet.)
	const first = games.get(600)!;
	assert.strictEqual(
		tourneyGameLine(first),
		"NCAA Tournament · East · First Round",
	);
	assert.deepEqual(first.seeds, { 1001: 1 });
	assert.strictEqual(games.get(700), undefined);

	// A file's round names.
	assert.strictEqual(
		tourneyGameLine(
			tourneyGameInRow(row, 600, {
				rounds: { national: ["Title", "Semis", "E8", "S16", "R32", "R64"] },
			})!,
		),
		"NCAA Tournament · East · R64",
	);

	// An early-season event: no seeds.
	const event: CollegePlayoffSeries = {
		season: 1_000_000_000 + 2027 * 10_000 + 1000,
		currentRound: 0,
		series: [
			[
				{
					home: { tid: 1, cid: 0, seed: 1, won: 0 },
					away: { tid: 4, cid: 0, seed: 4, won: 0 },
					gids: [11],
				},
			],
			[],
		],
		college: {
			season: 2027,
			kind: "event" as const,
			name: "Maui Invitational",
		},
	};
	const semi = tourneyGameInRow(event, 11, undefined)!;
	assert.strictEqual(tourneyGameLine(semi), "Maui Invitational · Semifinal");
	assert.strictEqual(semi.seeds, undefined);

	// Each game links to its own tournament's page: the national one's has
	// none of its own (/playoffs/<season>/college), the others' do.
	assert.strictEqual(opening.page, undefined);
	assert.strictEqual(semi.page, "event_0");
	const conf: CollegePlayoffSeries = {
		...event,
		season: 1_000_000_000 + 2027 * 10_000 + 100 + 7,
		college: {
			season: 2027,
			kind: "confTourney" as const,
			name: "SEC Tournament",
			cid: 7,
		},
	};
	assert.strictEqual(tourneyGameInRow(conf, 11, undefined)!.page, "conf_7");
	const second: CollegePlayoffSeries = {
		...event,
		season: 1_000_000_000 + 2027 * 10_000 + 1,
		college: { season: 2027, kind: "nit" as const, name: "NIT" },
	};
	assert.strictEqual(
		tourneyGameInRow(second, 11, undefined)!.page,
		"invitational",
	);
	for (const r of [row, event, conf, second]) {
		const parsed = parseCollegeTourneyPage(collegeTourneyPageOfRow(r));
		assert.strictEqual(
			parsed.kind,
			{ ncaa: "national", nit: "second", confTourney: "conf", event: "event" }[
				r.college.kind
			],
		);
		if (parsed.kind === "conf" || parsed.kind === "event") {
			assert.strictEqual(parsed.id, collegeTourneyIdOfRow(r));
		}
	}
	assert.deepEqual(parseCollegeTourneyPage("conf"), { kind: "conf" });
	assert.deepEqual(collegeTourneyUrlParts(2027, "conf_7"), [
		"playoffs",
		2027,
		"college",
		"conf_7",
	]);
	assert.deepEqual(collegeTourneyUrlParts(2027, undefined), [
		"playoffs",
		2027,
		"college",
	]);
});
