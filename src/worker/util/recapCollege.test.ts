import { assert, describe, test } from "vitest";
import { getAutoRecap, getAutoDayRecap } from "./getAutoRecap.ts";
import type {
	RecapGame,
	RecapPlayer,
	RecapTeam,
} from "./getDayGamesForRecap.ts";
import { withCollegeDayTags } from "./recapCollegeText.ts";

// A college game told in college words: the schools' ranks and conference
// records, halves, the tournament it was in, what it meant.

const player = (p: Partial<RecapPlayer> & { name: string }): RecapPlayer => ({
	pid: 0,
	min: 30,
	pts: 0,
	reb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tov: 0,
	fg: 0,
	fga: 0,
	tp: 0,
	tpa: 0,
	ft: 0,
	fta: 0,
	pf: 0,
	...p,
});

const roster = (pid: number, names: string[], pts: number[]) =>
	names.map((name, i) =>
		player({
			pid: pid + i,
			name,
			pts: pts[i]!,
			reb: 4 + i,
			ast: 2,
			fg: Math.round(pts[i]! / 2.4),
			fga: Math.round(pts[i]! / 1.1),
			ft: 2,
			fta: 3,
			tp: 1,
			tpa: 3,
		}),
	);

const herons = (over: Partial<RecapTeam> = {}): RecapTeam => ({
	tid: 100001,
	region: "Durham",
	name: "Blue Herons",
	abbrev: "DUR",
	pts: 78,
	ptsQtrs: [40, 38],
	record: { won: 14, lost: 3 },
	college: { rank: 5, conf: "CPC", confRecord: { won: 5, lost: 1 } },
	players: roster(
		10,
		["Devin Nash", "Franz Owens", "Trey Rivers", "Amen Simmons", "Cade Reed"],
		[24, 18, 14, 12, 10],
	),
	...over,
});

const seahawks = (over: Partial<RecapTeam> = {}): RecapTeam => ({
	tid: 100002,
	region: "Wilmington",
	name: "Seahawks",
	abbrev: "WIL",
	pts: 66,
	ptsQtrs: [33, 33],
	record: { won: 9, lost: 8 },
	college: { conf: "CPC", confRecord: { won: 2, lost: 4 } },
	players: roster(
		20,
		[
			"Quentin King",
			"Xavier Lowry",
			"Devin Mathis",
			"Franz Nowell",
			"Cade Thorne",
		],
		[20, 16, 12, 10, 8],
	),
	...over,
});

const gameOf = (
	home: RecapTeam,
	away: RecapTeam,
	over: Partial<RecapGame> = {},
): RecapGame => ({
	gid: 202600077,
	day: 40,
	overtimes: 0,
	winnerTid: home.pts > away.pts ? home.tid : away.tid,
	playoffs: false,
	teams: [home, away],
	clutchPlays: [],
	college: { kind: "conf" },
	...over,
});

describe("college game recaps", () => {
	test("rank in the headline, rank and conference record in the lede, halves", () => {
		const recap = getAutoRecap(gameOf(herons(), seahawks()), { wire: true });
		const headline = recap.split("\n")[0]!;
		assert.include(headline, "No. 5 Blue Herons");
		assert.match(recap, /[Tt]he No\. 5 Blue Herons \(14-3, 5-1 CPC\)/);
		assert.include(recap, "(9-8, 2-4 CPC)");
		assert.notMatch(recap, /quarter/);
	});

	test("a national tournament game: seeds, the round, the next one, a season over", () => {
		const game = gameOf(
			herons({
				record: { won: 27, lost: 6 },
				college: { rank: 5, conf: "CPC", seed: 2 },
			}),
			seahawks({
				record: { won: 22, lost: 11 },
				college: { conf: "CPC", seed: 7 },
			}),
			{
				neutral: true,
				college: {
					kind: "ncaa",
					tourney: {
						kind: "ncaa",
						name: "National Tournament",
						round: "Second Round",
						fromLast: 4,
						nextRound: "Regional Semifinal",
						next: { name: "the Tucson Wildcats" },
					},
				},
			},
		);
		const recap = getAutoRecap(game, { wire: true });
		const headline = recap.split("\n")[0]!;
		assert.include(headline, "No. 2 seed Blue Herons");
		assert.include(headline, "No. 7 seed Seahawks");
		assert.include(recap, "in the Second Round of the National Tournament");
		assert.include(recap, "second-seeded Blue Herons");
		assert.include(recap, "The Seahawks' season ended at 22-11.");
		assert.include(
			recap,
			"### Up next\n\nBlue Herons: Face the Tucson Wildcats in the Regional Semifinals.",
		);
	});

	test("the better seed winning is no upset, whatever the line said", () => {
		const game = gameOf(
			herons({ college: { conf: "CPC", seed: 4 } }),
			seahawks({ college: { conf: "CPC", seed: 13 } }),
			{
				neutral: true,
				spread: { favTid: 100002, points: 7 },
				college: {
					kind: "ncaa",
					tourney: {
						kind: "ncaa",
						name: "National Tournament",
						round: "First Round",
						fromLast: 5,
						nextRound: "Second Round",
					},
				},
			},
		);
		const recap = getAutoRecap(game, { wire: true });
		assert.notMatch(recap.split("\n")[0]!, /upset|stun|knock off/);
		assert.notMatch(recap, /underdogs/);
	});

	test("an unranked school beating a top-5 one stuns it", () => {
		const game = gameOf(
			seahawks({
				pts: 74,
				college: {
					conf: "CPC",
					confRecord: { won: 2, lost: 4 },
					rankedWins: 0,
				},
			}),
			herons({ pts: 70, college: { rank: 3, conf: "CPC" } }),
		);
		const recap = getAutoRecap(game, { wire: true });
		assert.match(
			recap.split("\n")[0]!,
			/(?:upset|knock off|stun) No\. 3 Blue Herons/,
		);
		assert.include(recap, "first win over a ranked team this season");
	});

	test("a conference title game wins the automatic bid", () => {
		const game = gameOf(herons(), seahawks(), {
			neutral: true,
			college: {
				kind: "confTourney",
				tourney: {
					kind: "confTourney",
					name: "Coastal Piedmont Tournament",
					round: "Final",
					fromLast: 0,
					bidTo: "National Tournament",
				},
			},
		});
		const recap = getAutoRecap(game, { wire: true });
		assert.include(recap.split("\n")[0]!, "win Coastal Piedmont Tournament");
		assert.include(recap, "to win the Coastal Piedmont Tournament");
		assert.include(
			recap,
			"earned the CPC's automatic bid to the National Tournament.",
		);
	});

	test("a neutral site's next game is played, not hosted", () => {
		const game = gameOf(
			herons({
				nextGame: {
					day: 42,
					daysAway: 2,
					home: true,
					neutral: true,
					oppTid: 100009,
					oppName: "Wildcats",
					oppAbbrev: "TUC",
					oppRegion: "Tucson",
				},
			}),
			seahawks(),
		);
		const recap = getAutoRecap(game, { wire: true });
		assert.include(recap, "Blue Herons: Play the Tucson Wildcats.");
	});
});

describe("college night roundups", () => {
	test("ranks on the items and each school's first mention", () => {
		const night = [gameOf(herons(), seahawks())];
		const text = withCollegeDayTags(
			getAutoDayRecap({ season: 2026, day: 40, playoffs: false, games: night }),
			night,
		);
		assert.include(text, "No. 5 Blue Herons");
		assert.notInclude(text, "Around the league");
		assert.notMatch(text, /No\. 5 No\. 5/);
	});
});
