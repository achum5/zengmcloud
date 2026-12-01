import { assert, describe, test } from "vitest";
import {
	bigGames,
	CARD_KINDS,
	cardShines,
	careerMilestones,
	draftCardLabel,
	playoffCardLabel,
	type CareerCounts,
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
		for (const id of ["silver", "black", "insert", "milestone", "playoffs"]) {
			assert.isTrue(cardShines(id), id);
		}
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
