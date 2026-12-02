import { assert, describe, test } from "vitest";
import {
	bigGames,
	bigSeasons,
	CARD_KINDS,
	cardShines,
	careerMilestones,
	draftCardLabel,
	farewellCard,
	leaderCard,
	playoffCardLabel,
	teamLeaders,
	type CareerCounts,
	type SeasonTotals,
	type TeamLine,
} from "./cardKinds.ts";
import { CARD_TIERS } from "./cardTiers.ts";

const counts = (some: Partial<CareerCounts>): CareerCounts => ({
	pts: 0,
	trb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	tp: 0,
	gp: 0,
	...some,
});

describe("kinds of cards", () => {
	test("no kind shares an id with a version", () => {
		const ids = [
			...CARD_TIERS.map((tier) => tier.id as string),
			...CARD_KINDS.map((kind) => kind.id as string),
		];
		assert.strictEqual(new Set(ids).size, ids.length);
	});

	test("everything but a base card and a traded card is on foil", () => {
		assert.isFalse(cardShines(undefined));
		assert.isFalse(cardShines("base"));
		assert.isFalse(cardShines("traded"));
		for (const id of [
			"silver",
			"black",
			"insert",
			"leader",
			"milestone",
			"feat",
			"playoffs",
			"farewell",
		]) {
			assert.isTrue(cardShines(id), id);
		}
	});
});

const line = (
	pid: number,
	gp: number,
	pts: number,
	trb: number,
	ast: number,
): TeamLine => ({ pid, gp, pts, trb, ast });

describe("team leaders", () => {
	test("the most a game in points, rebounds and assists", () => {
		const leaders = teamLeaders([
			line(1, 80, 2000, 400, 300),
			line(2, 82, 1200, 900, 150),
			line(3, 70, 700, 200, 630),
			line(4, 60, 300, 100, 60),
		]);
		assert.deepStrictEqual(
			[...leaders],
			[
				[1, [{ stat: "pts", perGame: 25 }]],
				[2, [{ stat: "trb", perGame: 900 / 82 }]],
				[3, [{ stat: "ast", perGame: 9 }]],
			],
		);
	});

	test("one player can lead in more than one", () => {
		const leaders = teamLeaders([
			line(1, 82, 2050, 820, 410),
			line(2, 82, 820, 410, 574),
		]);
		assert.deepStrictEqual(leaders.get(1), [
			{ stat: "pts", perGame: 25 },
			{ stat: "trb", perGame: 10 },
		]);
		assert.deepStrictEqual(leaders.get(2), [{ stat: "ast", perGame: 7 }]);
	});

	test("a few games for the team lead nobody", () => {
		// 30 a game in 20 games, on a team whose busiest player was in 82.
		const leaders = teamLeaders([
			line(1, 20, 600, 60, 40),
			line(2, 82, 1640, 500, 300),
			line(3, 41, 410, 451, 100),
		]);
		assert.isUndefined(leaders.get(1));
		assert.deepStrictEqual(leaders.get(2), [
			{ stat: "pts", perGame: 20 },
			{ stat: "ast", perGame: 300 / 82 },
		]);
		// Half as many games is enough.
		assert.deepStrictEqual(leaders.get(3), [{ stat: "trb", perGame: 11 }]);
	});

	test("early in a season, the games so far are what count", () => {
		const leaders = teamLeaders([line(1, 2, 50, 10, 4), line(2, 3, 60, 30, 9)]);
		assert.deepStrictEqual(leaders.get(1), [{ stat: "pts", perGame: 25 }]);
		assert.strictEqual(leaders.get(2)!.length, 2);
	});

	test("a tie goes to the one with more in all", () => {
		const leaders = teamLeaders([
			line(1, 60, 1200, 0, 0),
			line(2, 80, 1600, 0, 0),
		]);
		assert.deepStrictEqual([...leaders.keys()], [2]);
	});

	test("nobody before a game is played, nobody for a stat at zero", () => {
		assert.strictEqual(teamLeaders([]).size, 0);
		assert.strictEqual(teamLeaders([line(1, 0, 0, 0, 0)]).size, 0);
		assert.deepStrictEqual(teamLeaders([line(1, 1, 8, 0, 0)]).get(1), [
			{ stat: "pts", perGame: 8 },
		]);
	});

	test("what the card says", () => {
		assert.deepStrictEqual(
			leaderCard([{ stat: "pts", perGame: 24.26 }], "CHI"),
			{
				label: "Team Leader",
				special: "Team Leader · PTS",
				fact: "Led CHI: 24.3 pts",
			},
		);
		assert.deepStrictEqual(
			leaderCard(
				[
					{ stat: "pts", perGame: 31 },
					{ stat: "trb", perGame: 11.04 },
					{ stat: "ast", perGame: 8.96 },
				],
				"DEN",
			),
			{
				label: "Team Leader",
				special: "Team Leader · PTS, REB, AST",
				fact: "Led DEN: 31.0 pts, 11.0 reb, 9.0 ast",
			},
		);
	});
});

describe("a farewell card", () => {
	const career = {
		lastSeason: 2031,
		draftYear: 2016,
		retiredYear: 2031,
		bornYear: 1995,
	};

	test("with the last season of a long career", () => {
		assert.deepStrictEqual(farewellCard(career), {
			label: "Final Season",
			fact: "Retired in 2031 at age 36",
		});
	});

	test("twelve years from his draft, no fewer", () => {
		assert.isDefined(farewellCard({ ...career, draftYear: 2019 }));
		assert.isUndefined(farewellCard({ ...career, draftYear: 2020 }));
		assert.isUndefined(farewellCard({ ...career, draftYear: undefined }));
	});

	test("an All-Star gets one however short his career", () => {
		assert.isDefined(
			farewellCard({ ...career, draftYear: 2026, allStar: true }),
		);
		assert.isDefined(
			farewellCard({ ...career, draftYear: undefined, allStar: true }),
		);
	});

	test("the year he retired, if he sat out before it", () => {
		assert.strictEqual(
			farewellCard({ ...career, retiredYear: 2033 })!.fact,
			"Retired in 2033 at age 38",
		);
	});

	test("his last season if the year he retired is missing or wrong", () => {
		for (const retiredYear of [undefined, Infinity, 2020]) {
			assert.strictEqual(
				farewellCard({ ...career, retiredYear })!.fact,
				"Retired in 2031 at age 36",
			);
		}
		assert.strictEqual(
			farewellCard({ ...career, bornYear: undefined })!.fact,
			"Retired in 2031",
		);
	});

	test("none for a player who died while he was playing", () => {
		assert.isUndefined(farewellCard({ ...career, diedYear: 2031 }));
		assert.isUndefined(
			farewellCard({ ...career, diedYear: 2031, allStar: true }),
		);
		assert.isDefined(farewellCard({ ...career, diedYear: 2060 }));
	});
});

describe("career milestones", () => {
	test("a card the season he passes a round number", () => {
		assert.deepStrictEqual(
			careerMilestones(counts({ pts: 9100 }), counts({ pts: 10950 })),
			[{ label: "10,000 Career Points", fact: "10,000th career point" }],
		);
	});

	test("none before the first mark, none between marks", () => {
		assert.deepStrictEqual(
			careerMilestones(counts({ pts: 7000 }), counts({ pts: 9999 })),
			[],
		);
		assert.deepStrictEqual(
			careerMilestones(counts({ pts: 10000 }), counts({ pts: 14999 })),
			[],
		);
	});

	test("the marks after the first come a step apart", () => {
		assert.strictEqual(
			careerMilestones(counts({ pts: 14000 }), counts({ pts: 15000 }))[0]!
				.label,
			"15,000 Career Points",
		);
		assert.strictEqual(
			careerMilestones(counts({ gp: 1240 }), counts({ gp: 1260 }))[0]!.label,
			"1,250 Career Games",
		);
	});

	test("two marks of one kind in a season make one card, the higher", () => {
		assert.deepStrictEqual(
			careerMilestones(counts({ stl: 990 }), counts({ stl: 1510 })).map(
				(m) => m.label,
			),
			["1,500 Career Steals"],
		);
	});

	test("one of each kind he passed, said the right way", () => {
		const passed = careerMilestones(
			counts({ trb: 4900, ast: 4990, blk: 999, tp: 1499, gp: 999 }),
			counts({ trb: 5600, ast: 5001, blk: 1001, tp: 1503, gp: 1001 }),
		);
		assert.deepStrictEqual(
			passed.map((m) => m.label),
			[
				"5,000 Career Rebounds",
				"5,000 Career Assists",
				"1,000 Career Blocks",
				"1,500 Career Three-Pointers",
				"1,000 Career Games",
			],
		);
		assert.strictEqual(passed[3]!.fact, "1,500th career three-pointer");
	});
});

describe("big games", () => {
	test("the game's own marks: 50 points, 25 rebounds, 20 assists", () => {
		assert.deepStrictEqual(bigGames({ pts: 49, trb: 24, ast: 19 }, 2016), []);
		assert.deepStrictEqual(bigGames({ pts: 61, trb: 25, ast: 20 }, 2016), [
			{ label: "61-Point Game", fact: "61 points in a game in 2016" },
			{ label: "25-Rebound Game", fact: "25 rebounds in a game in 2016" },
			{ label: "20-Assist Game", fact: "20 assists in a game in 2016" },
		]);
	});

	test("steals, blocks and threes from ten", () => {
		assert.deepStrictEqual(
			bigGames({ stl: 10, blk: 11, tp: 12 }, 2016).map((g) => g.label),
			["10-Steal Game", "11-Block Game", "12 Threes in a Game"],
		);
	});

	test("a quadruple-double, a five-by-five, ten triple-doubles", () => {
		assert.deepStrictEqual(bigGames({ td: 9, qd: 0, fxf: 0 }, 2016), []);
		assert.deepStrictEqual(bigGames({ td: 14, qd: 1, fxf: 2 }, 2016), [
			{ label: "Quadruple-Double", fact: "A quadruple-double in 2016" },
			{ label: "Five-by-Five", fact: "A five-by-five in 2016" },
			{ label: "14 Triple-Doubles", fact: "14 triple-doubles in 2016" },
		]);
	});

	test("playoff games say so, and count no triple-doubles", () => {
		assert.deepStrictEqual(
			bigGames({ pts: 55, td: 12, qd: 1 }, 2016, { playoffs: true }),
			[
				{
					label: "55-Point Playoff Game",
					fact: "55 points in a 2016 playoff game",
				},
				{
					label: "Playoff Quadruple-Double",
					fact: "A 2016 playoff quadruple-double",
				},
			],
		);
	});

	test("shorter games lower the marks", () => {
		assert.strictEqual(bigGames({ pts: 42 }, 2016, { factor: 0.8 }).length, 1);
		assert.strictEqual(bigGames({ pts: 39 }, 2016, { factor: 0.8 }).length, 0);
	});
});

// A season of 82 games at these numbers a game, and these shots made and
// tried.
const year = (
	a: Partial<Record<"pts" | "trb" | "ast" | "stl" | "blk", number>>,
	shots: Partial<SeasonTotals> = {},
	gp = 82,
): SeasonTotals => ({
	gp,
	pts: Math.round((a.pts ?? 12) * gp),
	trb: Math.round((a.trb ?? 4) * gp),
	ast: Math.round((a.ast ?? 3) * gp),
	stl: Math.round((a.stl ?? 1) * gp),
	blk: Math.round((a.blk ?? 0.5) * gp),
	fg: 350,
	fga: 800,
	tp: 100,
	tpa: 290,
	ft: 180,
	fta: 230,
	...shots,
});

describe("big seasons", () => {
	test("an ordinary season is no card", () => {
		assert.deepStrictEqual(bigSeasons(year({}), 2030), []);
		assert.deepStrictEqual(
			bigSeasons(
				year({ pts: 24, trb: 12.9, ast: 9.9, stl: 2.4, blk: 2.4 }),
				2030,
			),
			[],
		);
	});

	test("the averages: 30 points, 13 rebounds, 10 assists, 2.5 steals or blocks", () => {
		assert.deepStrictEqual(bigSeasons(year({ pts: 31.5 }), 2030), [
			{ label: "31.5 Points a Game", fact: "31.5 points a game in 2030" },
		]);
		assert.deepStrictEqual(
			bigSeasons(
				year({ pts: 9, trb: 14, ast: 11, stl: 2.5, blk: 3 }),
				2030,
			).map((s) => s.label),
			[
				"14.0 Rebounds a Game",
				"11.0 Assists a Game",
				"2.5 Steals a Game",
				"3.0 Blocks a Game",
			],
		);
	});

	test("an average counts only over most of a season", () => {
		// 57 of 82 games is under seven tenths; 58 is over.
		assert.deepStrictEqual(bigSeasons(year({ trb: 15 }, {}, 57), 2030), []);
		assert.strictEqual(bigSeasons(year({ trb: 15 }, {}, 58), 2030).length, 1);
		// Early in a season nobody has one yet.
		assert.deepStrictEqual(bigSeasons(year({ pts: 40 }, {}, 5), 2030), []);
	});

	test("2,000 points, if not 30 a game", () => {
		assert.deepStrictEqual(bigSeasons(year({ pts: 25 }), 2030), [
			{ label: "2,050-Point Season", fact: "2,050 points in 2030" },
		]);
		// One card for his scoring, not two.
		assert.deepStrictEqual(
			bigSeasons(year({ pts: 32 }), 2030).map((s) => s.label),
			["32.0 Points a Game"],
		);
		assert.deepStrictEqual(bigSeasons(year({ pts: 24.3 }), 2030), []);
	});

	test("300 threes", () => {
		assert.deepStrictEqual(bigSeasons(year({}, { tp: 312, tpa: 800 }), 2030), [
			{ label: "312 Threes in a Season", fact: "312 threes in 2030" },
		]);
		assert.deepStrictEqual(
			bigSeasons(year({}, { tp: 299, tpa: 800 }), 2030),
			[],
		);
	});

	test("averaging a triple-double", () => {
		assert.deepStrictEqual(
			bigSeasons(year({ pts: 22, trb: 10.2, ast: 10.1 }), 2030),
			[
				{ label: "10.1 Assists a Game", fact: "10.1 assists a game in 2030" },
				{
					label: "Triple-Double Average",
					fact: "Averaged a triple-double in 2030",
				},
			],
		);
	});

	test("a 50-40-90 season needs the makes as well as the percentages", () => {
		const shots = { fg: 400, fga: 790, tp: 150, tpa: 370, ft: 200, fta: 220 };
		assert.deepStrictEqual(bigSeasons(year({}, shots), 2030), [
			{ label: "50-40-90 Season", fact: "A 50-40-90 season in 2030" },
		]);
		assert.deepStrictEqual(
			bigSeasons(year({}, { ...shots, fta: 225 }), 2030),
			[],
		);
		assert.deepStrictEqual(
			bigSeasons(year({}, { ...shots, tp: 60, tpa: 140 }), 2030),
			[],
		);
	});

	test("a shorter season or shorter games lower the marks", () => {
		// 50 games: 1,220 points is the pile, 35 games the share.
		assert.deepStrictEqual(
			bigSeasons(year({ pts: 25 }, {}, 50), 2030, { numGames: 50 }).map(
				(s) => s.label,
			),
			["1,250-Point Season"],
		);
		assert.strictEqual(
			bigSeasons(year({ trb: 13 }, {}, 35), 2030, { numGames: 50 }).length,
			1,
		);
		assert.strictEqual(
			bigSeasons(year({ pts: 26 }), 2030, { factor: 0.85 }).length,
			1,
		);
		assert.deepStrictEqual(
			bigSeasons(year({ pts: 26 }), 2030, { factor: 0.85 }).map((s) => s.label),
			["26.0 Points a Game"],
		);
	});

	test("nothing for a player who never got in a game", () => {
		assert.deepStrictEqual(bigSeasons(year({}, {}, 0), 2030), []);
	});
});

describe("what the other cards say", () => {
	test("a playoff card is named for a late round only", () => {
		assert.strictEqual(playoffCardLabel(2016, undefined), "2016 Playoffs");
		assert.strictEqual(playoffCardLabel(2016, "1st round"), "2016 Playoffs");
		assert.strictEqual(playoffCardLabel(2016, "2nd round"), "2016 Playoffs");
		assert.strictEqual(
			playoffCardLabel(2016, "play-in tournament"),
			"2016 Playoffs",
		);
		assert.strictEqual(
			playoffCardLabel(2016, "conference finals"),
			"2016 Conference Finals",
		);
		assert.strictEqual(playoffCardLabel(2016, "finals"), "2016 Finals");
	});

	test("a draft card", () => {
		assert.strictEqual(
			draftCardLabel({ year: 2015, round: 1, pick: 4 }),
			"2015 Draft · Rd 1, Pick 4",
		);
	});
});
