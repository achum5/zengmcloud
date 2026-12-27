import { assert, describe, test } from "vitest";
import {
	defaultAwards,
	defaultAwardsBasketball,
} from "../../common/defaultGameAttributes.ts";
import type { AwardSettings, PlayerAward } from "../../common/types.ts";
import {
	firstPantheonSeason,
	honorOf,
	PANTHEON_LEVELS,
	PANTHEON_POINTS,
	pantheonCareer,
	rankPantheon,
	seasonBests,
	seatPantheon,
	type PantheonCareer,
	type SeasonState,
} from "./pantheon.ts";

const SETTINGS = [
	...Object.values(defaultAwards),
	...Object.values(defaultAwardsBasketball),
] as AwardSettings;

const award = (shortName: string, rank: number, numTeams?: number) =>
	({
		season: 2020,
		shortName,
		name: "Whatever it's called",
		index: 0,
		rank,
		numTeams,
	}) as PlayerAward;

const OVER: SeasonState = {
	season: 2100,
	regularSeasonOver: true,
	playoffsOver: true,
	numGames: () => 82,
	numGamesToTitle: () => 16,
	gameLength: 1,
};

const line = (season: number, value: number, tid = 0) => ({
	season,
	tid,
	value,
	gp: 82,
	pts: 0,
	trb: 0,
	ast: 0,
});

let pid = 0;
const career = (over: Partial<PantheonCareer>): PantheonCareer => ({
	pid: pid++,
	firstName: "A",
	lastName: "B",
	retiredYear: Infinity,
	regular: [],
	playoffs: [],
	honors: [],
	...over,
});

// 30 teams of 10 men a season, every one of them worth 10.
const league = (seasons: number[], value = 10) =>
	Array.from({ length: 300 }, (_, i) =>
		career({ regular: seasons.map((year) => line(year, value, i % 30)) }),
	);

const rank = (careers: PantheonCareer[], through?: number, state = OVER) =>
	rankPantheon(careers, seasonBests(careers, state), through);

describe("honorOf", () => {
	test("by what the award is for", () => {
		assert.deepStrictEqual(honorOf(award("MVP", 4), SETTINGS), {
			honor: "mvp",
			rank: 4,
		});
		assert.strictEqual(
			honorOf(award("ALL", 2, 3), SETTINGS)?.honor,
			"allLeague",
		);
		assert.strictEqual(
			honorOf(award("DEF", 1, 2), SETTINGS)?.honor,
			"allDefensive",
		);
		assert.strictEqual(honorOf(award("DPOY", 1), SETTINGS)?.honor, "dpoy");
		assert.isUndefined(honorOf(award("DPOY", 2), SETTINGS));
		assert.strictEqual(honorOf(award("FMVP", 1), SETTINGS)?.honor, "finalsMvp");
		for (const shortName of ["SFMVP", "ROY", "SMOY", "MIP"]) {
			assert.isUndefined(honorOf(award(shortName, 1), SETTINGS), shortName);
		}
		assert.isUndefined(honorOf(award("ALR", 1, 2), SETTINGS));
	});

	test("in a league with awards of its own", () => {
		const settings = [
			{
				shortName: "BEST",
				name: "Best Five",
				formula: "pts",
				showStats: "offense",
				numTeams: 2,
			},
			{
				shortName: "BAD",
				name: "Worst Player",
				formula: "-pts",
				showStats: "offense",
			},
		] as AwardSettings;
		assert.strictEqual(
			honorOf(award("BEST", 1, 2), settings)?.honor,
			"allLeague",
		);
		assert.isUndefined(honorOf(award("BAD", 1), settings));
		// Won before the league dropped it
		assert.strictEqual(honorOf(award("MVP", 1), settings)?.honor, "mvp");
	});

	test("as awards used to be written down", () => {
		const old = (type: string) => honorOf({ season: 2020, type }, SETTINGS);
		assert.deepStrictEqual(old("Second Team All-League"), {
			honor: "allLeague",
			rank: 2,
		});
		assert.strictEqual(old("Won Championship")?.honor, "title");
		assert.strictEqual(old("Most Valuable Player")?.honor, "mvp");
		assert.deepStrictEqual(old("League Blocks Leader"), {
			honor: "leader",
			rank: 1,
			stat: "blk",
		});
		assert.isUndefined(old("College Player of the Year"));
		assert.isUndefined(old("Rookie of the Year"));
	});
});

test("a career is his pro seasons, two teams in one of them together", () => {
	const row = (over: object) => ({
		season: 2020,
		tid: 1,
		playoffs: false,
		gp: 40,
		min: 1000,
		ows: 2,
		dws: 2,
		ewa: 6,
		pts: 800,
		orb: 50,
		drb: 150,
		ast: 100,
		...over,
	});
	const out = pantheonCareer(
		{
			pid: 5,
			firstName: "",
			lastName: "Solo",
			retiredYear: Infinity,
			stats: [
				row({}),
				row({ tid: 2 }),
				row({ playoffs: true, tid: 2 }),
				row({ season: 2021, gp: 0, min: 0 }),
			],
			awards: [award("MVP", 1)],
		} as any,
		SETTINGS,
	)!;
	assert.strictEqual(out.regular.length, 1);
	assert.include(out.regular[0], { value: 10, gp: 80, trb: 400, tid: 2 });
	assert.strictEqual(out.playoffs[0]!.value, 5);
	assert.strictEqual(out.honors.length, 1);
});

describe("seasons count the same", () => {
	test("whatever the best of them were worth", () => {
		const star = (year: number, value: number) =>
			career({ regular: [line(year, value)] });
		const careers = [
			...league([2000]),
			...league([2050], 30),
			star(2000, 20),
			star(2050, 60),
		];
		const [a, b] = rank(careers);
		assert.closeTo(a!.total, b!.total, 1e-9);
	});

	test("one that has just started isn't a great one yet", () => {
		const careers = league([2000]);
		const star = careers[0]!;
		star.regular.push(line(2001, 0.5));
		for (const other of careers.slice(1)) {
			other.regular.push(line(2001, 0.1));
		}
		const state = { ...OVER, season: 2001, regularSeasonOver: false };
		const row = rank(careers, undefined, state).find((r) => r.career === star)!;
		assert.closeTo(row.seasons[1]!.share, 0.05, 1e-9);
	});

	test("one with only a few of its players on file goes by one with them all", () => {
		// Today's players, whose first seasons are here without the men they
		// played against.
		const careers = league([2020]);
		careers[0]!.regular.unshift(line(2003, 5), {
			...line(2004, 5),
			gp: 41,
		});
		const { norms } = seasonBests(careers, OVER);
		assert.strictEqual(norms.get(2003)!.regular, 10);
		// Half as many games
		assert.strictEqual(norms.get(2004)!.regular, 5);
	});
});

test("a title goes by his place on the team that won it", () => {
	const title = { season: 2000, honor: "title" as const, rank: 1 };
	const champion = (value?: number) =>
		career({
			regular: [line(2000, 10)],
			playoffs: value === undefined ? [] : [line(2000, value)],
			honors: [title],
		});
	const men = [champion(4), champion(3), champion(1), champion()];
	const rows = rank([...league([2000]), ...men]);
	assert.deepStrictEqual(
		men.map((man) => rows.find((row) => row.career === man)!.points.titles),
		[
			PANTHEON_POINTS.titleBest,
			PANTHEON_POINTS.titleSecond,
			PANTHEON_POINTS.titleOther / 4,
			0,
		],
	);
});

test("his peak is his best three seasons in a row", () => {
	const star = career({
		regular: [20, 5, 10, 10, 10, 5].map((value, i) => line(2000 + i, value)),
	});
	const { norms, ...bests } = seasonBests([star], OVER);
	const row = rankPantheon([star], {
		...bests,
		norms: new Map(
			[...norms.keys()].map((season) => [season, { regular: 20, playoffs: 0 }]),
		),
	})[0]!;
	assert.deepStrictEqual(row.peak, [2000, 2001, 2002]);
	assert.closeTo(row.points.peak, (PANTHEON_POINTS.peak * 1.75) / 3, 1e-9);
	// 5 of 20 isn't a quality season
	assert.strictEqual(row.points.quality, 4 * PANTHEON_POINTS.quality);
});

test("the 42 Club takes a title run's games, and 42 of them a night", () => {
	const run = (season: number, gp: number, perGame: number) => ({
		...line(season, 5),
		gp,
		pts: gp * (perGame - 15),
		trb: gp * 10,
		ast: gp * 5,
	});
	const star = career({
		playoffs: [run(2000, 13, 42), run(2001, 12, 50), run(2002, 20, 41)],
	});
	const club = (state: SeasonState) =>
		rank([star], undefined, state)[0]!.club42;
	assert.deepStrictEqual(club(OVER), [2000]);
	assert.deepStrictEqual(
		club({ ...OVER, numGamesToTitle: () => 8 }),
		[2000, 2001],
	);
	assert.deepStrictEqual(club({ ...OVER, gameLength: 0.9 }), [2000, 2002]);
});

test("as of a past season, nothing after it counts", () => {
	const careers = league([2000, 2001]);
	const late = careers[7]!;
	late.honors.push({ season: 2001, honor: "mvp", rank: 1 });
	assert.strictEqual(rank(careers)[0]!.career, late);
	const then = rank(careers, 2000).find((row) => row.career === late)!;
	assert.strictEqual(then.points.mvp, 0);
	assert.strictEqual(then.seasons.length, 1);
});

test("the first season somebody had a seat", () => {
	const careers = league([2000, 2001, 2002, 2003]);
	assert.isUndefined(firstPantheonSeason(careers, seasonBests(careers, OVER)));
	for (const season of [2000, 2001, 2002]) {
		careers[3]!.honors.push({ season, honor: "mvp", rank: 1 });
	}
	assert.strictEqual(
		firstPantheonSeason(careers, seasonBests(careers, OVER)),
		// 20 for the MVP and 2 for the season, a year, and 10 for the peak
		2001,
	);
});

test("a level takes the players with the points for it, till its seats are gone", () => {
	const rows = (totals: number[]) => totals.map((total) => ({ total }) as any);
	const seated = (totals: number[]) =>
		seatPantheon(rows(totals)).map((level) => level.rows.length);
	assert.deepStrictEqual(seated([210, 200, 100, 49]), [2, 0, 1, 0, 0]);
	assert.deepStrictEqual(seated(Array(500).fill(300)), [12, 12, 20, 24, 28]);
	assert.strictEqual(
		PANTHEON_LEVELS.reduce((sum, level) => sum + level.seats, 0),
		96,
	);
});
