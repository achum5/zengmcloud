import { assert, test } from "vitest";
import { collegePlayoffRow } from "../../../common/collegePlayoffSeries.ts";
import type { CollegeBracket } from "../../../common/collegeTypes.ts";
import { resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { bugLineInRow } from "./networks.ts";
import { bracketOfPlaced } from "./postseason.ts";

const FILE = {
	rounds: {
		national: [
			"National Championship",
			"Final Four",
			"Elite Eight",
			"Sweet 16",
			"Second Round",
			"First Round",
			"Opening Round",
		],
		conf: ["Championship", "Semifinals", "Quarterfinals"],
	},
	bug: { national: "NCAA {region} {round}" },
	bugRounds: {
		national: [
			"National Championship",
			"Final Four",
			"Elite Eight",
			"Sweet 16",
			"2nd Round",
			"1st Round",
		],
	},
};

test("the strip names a national tournament game's region and round", () => {
	resetG();
	g.setWithoutSavingToDB("collegeTourneyName", "NCAA Tournament");
	g.setWithoutSavingToDB("collegeTourneyNames", FILE);
	const placed = new Map<string, { sids: number[] }>();
	for (let region = 0; region < 4; region++) {
		for (let seed = 1; seed <= 16; seed++) {
			placed.set(`${region}-${seed}`, { sids: [region * 16 + seed] });
		}
	}
	const bracket = bracketOfPlaced(2026, placed, -1);
	for (const [i, game] of bracket.rounds[1]!.entries()) {
		game.gid = 1000 + i;
	}
	const row = collegePlayoffRow(bracket, 2026, () => 0);
	// Down the bracket: East, Midwest, West, South, 8 games each.
	assert.strictEqual(bugLineInRow(row, 1000, FILE), "NCAA East 1st Round");
	assert.strictEqual(bugLineInRow(row, 1008, FILE), "NCAA Midwest 1st Round");
	assert.strictEqual(bugLineInRow(row, 1031, FILE), "NCAA South 1st Round");
	assert.strictEqual(bugLineInRow(row, 999, FILE), undefined);
	// The game's own.
	assert.strictEqual(
		bugLineInRow(row, 1000, undefined),
		"NCAA Tournament · First Round",
	);
	g.setWithoutSavingToDB("collegeTourneyNames", undefined);
});

test("conference tournaments and events: name and round, placing games", () => {
	const conf: CollegeBracket = {
		id: "conf-3",
		kind: "confTourney",
		name: "SEC Tournament",
		cid: 3,
		rounds: [
			[
				{
					slots: [
						{ sid: 1, seed: 1 },
						{ sid: 8, seed: 8 },
					],
					day: 1,
					gid: 1,
				},
				{
					slots: [
						{ sid: 4, seed: 4 },
						{ sid: 5, seed: 5 },
					],
					day: 1,
					gid: 2,
				},
				{
					slots: [
						{ sid: 2, seed: 2 },
						{ sid: 7, seed: 7 },
					],
					day: 1,
					gid: 3,
				},
				{
					slots: [
						{ sid: 3, seed: 3 },
						{ sid: 6, seed: 6 },
					],
					day: 1,
					gid: 4,
				},
			],
			[],
			[],
		],
	};
	const confRow = collegePlayoffRow(conf, 2026, () => 3);
	assert.strictEqual(
		bugLineInRow(confRow, 2, FILE),
		"SEC Tournament · Quarterfinals",
	);
	assert.strictEqual(
		bugLineInRow(confRow, 2, undefined),
		"SEC Tournament · Quarterfinal",
	);

	const event: CollegeBracket = {
		id: "event-0",
		kind: "event",
		name: "Maui Invitational",
		rounds: [
			[
				{
					slots: [
						{ sid: 1, seed: 1 },
						{ sid: 4, seed: 4 },
					],
					day: 1,
					gid: 11,
					winner: 1,
				},
				{
					slots: [
						{ sid: 2, seed: 2 },
						{ sid: 3, seed: 3 },
					],
					day: 1,
					gid: 12,
					winner: 2,
				},
			],
			[
				{ slots: [{ sid: 1 }, { sid: 2 }], day: 2, gid: 13, label: "Final" },
				{
					slots: [{ sid: 4 }, { sid: 3 }],
					day: 2,
					gid: 14,
					label: "3rd place",
				},
			],
		],
	};
	const eventRow = collegePlayoffRow(event, 2026, () => 0);
	assert.strictEqual(
		bugLineInRow(eventRow, 11, FILE),
		"Maui Invitational · Semifinal",
	);
	assert.strictEqual(
		bugLineInRow(eventRow, 13, FILE),
		"Maui Invitational · Championship",
	);
	assert.strictEqual(
		bugLineInRow(eventRow, 14, FILE),
		"Maui Invitational · 3rd Place",
	);
});
