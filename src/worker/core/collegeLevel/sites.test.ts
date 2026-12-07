import { assert, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import {
	type CollegePlayoffSeries,
	collegePlayoffKey,
	REGION_ORDER,
} from "../../../common/collegePlayoffSeries.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { g } from "../../util/index.ts";
import { tournamentSite } from "./sites.ts";

// Where each round of the national tournament is played (2027's real host
// cities, built in), a conference's and an event's.

const team = (tid: number, seed: number) => ({ tid, cid: 0, seed, won: 0 });
const national = (): CollegePlayoffSeries => {
	const round64 = Array.from({ length: 32 }, (_, i) => ({
		home: team(schoolTid(2 * i), REGION_ORDER[(2 * i) % 16]!),
		away: team(schoolTid(2 * i + 1), REGION_ORDER[(2 * i + 1) % 16]!),
	}));
	return {
		season: collegePlayoffKey(2027, 0),
		currentRound: 1,
		series: [
			[
				...Array.from({ length: 60 }, (_, i) => ({ home: team(i, 1) })),
				...Array.from({ length: 4 }, (_, i) => ({
					home: team(schoolTid(200 + 2 * i), 16),
					away: team(schoolTid(201 + 2 * i), 16),
				})),
			],
			round64,
			[],
			[],
			[],
			[],
			[],
		],
		college: { season: 2027, kind: "ncaa", name: "National Tournament" },
	};
};
const game = { homeTid: schoolTid(0), awayTid: schoolTid(1) };

test("the national tournament: real host cities by round, two groups a city", async () => {
	resetG();
	g.setWithoutSavingToDB("season", 2027);
	await resetCache({});
	const row = national();
	const opening = await tournamentSite(row, 0, 60, game);
	assert.include(["Dayton", "Wichita"], opening!.city);
	assert.strictEqual(opening!.event, "National Tournament");
	assert.isAbove(opening!.crowd!.att, 8000);

	const firstCities: string[] = [];
	for (let i = 0; i < 32; i++) {
		firstCities.push((await tournamentSite(row, 1, i, game))!.city);
	}
	// A group of four (two games, then their second-round game) in one city.
	for (let k = 0; k < 16; k++) {
		assert.strictEqual(firstCities[2 * k], firstCities[2 * k + 1]);
		const second = await tournamentSite(row, 2, k, game);
		assert.strictEqual(second!.city, firstCities[2 * k]);
	}
	// Eight cities, four groups each (two groups' games, two a group).
	const counts = new Map<string, number>();
	for (const c of firstCities) {
		counts.set(c, (counts.get(c) ?? 0) + 1);
	}
	assert.strictEqual(counts.size, 8);
	assert.isTrue([...counts.values()].every((n) => n === 4));

	const regional = await tournamentSite(row, 3, 0, game);
	assert.include(
		["New York", "Kansas City", "San Antonio", "Los Angeles"],
		regional!.city,
	);
	const final = await tournamentSite(row, 6, 0, game);
	assert.strictEqual(final!.city, "Detroit");
	assert.isAbove(final!.crowd!.att, 60000);
});

test("a conference's tournament: the file's site, else a city its size", async () => {
	resetG();
	g.setWithoutSavingToDB("season", 2027);
	await resetCache({});
	const own = { city: "Kansas City", state: "MO", seats: 19000 };
	g.setWithoutSavingToDB("collegeConfs", [
		{ cid: 0, name: "One", abbrev: "ONE", tier: 1, tourneySite: own },
		{ cid: 1, name: "Four", abbrev: "FOUR", tier: 4 },
	]);
	const row = (cid: number): CollegePlayoffSeries => ({
		season: collegePlayoffKey(2027, 100 + cid),
		currentRound: 0,
		series: [
			[{ home: team(game.homeTid, 1), away: team(game.awayTid, 8) }],
			[],
			[],
		],
		college: { season: 2027, kind: "confTourney", name: "Tourney", cid },
	});
	const file = await tournamentSite(row(0), 0, 0, game);
	assert.strictEqual(file!.city, "Kansas City");
	assert.strictEqual(file!.event, "Tourney");
	const small = await tournamentSite(row(1), 0, 0, game);
	assert.isAtMost(small!.seats, 6000);
	assert.isBelow(small!.crowd!.att, file!.crowd!.att);

	// A season of its own (the file's site and floor that year) comes first.
	const court = { floorImageURL: "https://x/acc-2027.jpg" };
	g.setWithoutSavingToDB("collegeConfs", [
		{
			cid: 0,
			name: "One",
			abbrev: "ONE",
			tier: 1,
			tourneySite: own,
			tourneySites: {
				"2027": { city: "Greensboro", state: "NC", seats: 21000, court },
			},
		},
	]);
	const moved = await tournamentSite(row(0), 0, 0, game);
	assert.strictEqual(moved!.city, "Greensboro");
	assert.strictEqual(moved!.court?.floorImageURL, court.floorImageURL);
	const later = await tournamentSite(
		{ ...row(0), college: { ...row(0).college, season: 2028 } },
		0,
		0,
		game,
	);
	assert.strictEqual(later!.city, "Kansas City");
});

test("an early-season event: the file's site by its name", async () => {
	resetG();
	g.setWithoutSavingToDB("season", 2027);
	await resetCache({});
	const resort = {
		city: "Paradise Island",
		seats: 3500,
		kind: "ballroom" as const,
	};
	g.setWithoutSavingToDB("collegeTourneyNames", {
		events: [{ name: "Island Classic", size: 8, site: resort }],
	});
	const row: CollegePlayoffSeries = {
		season: collegePlayoffKey(2027, 1003),
		currentRound: 0,
		series: [
			[{ home: team(game.homeTid, 1), away: team(game.awayTid, 8) }],
			[],
			[],
		],
		college: { season: 2027, kind: "event", name: "Island Classic" },
	};
	const site = await tournamentSite(row, 0, 0, game);
	assert.strictEqual(site!.city, "Paradise Island");
	assert.strictEqual(site!.kind, "ballroom");
	assert.isAtMost(site!.crowd!.att, 3500);
});
