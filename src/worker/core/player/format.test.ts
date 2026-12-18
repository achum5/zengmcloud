import { assert, beforeAll, describe, test } from "vitest";
import { assert as typeAssert, type IsExact } from "conditional-type-checks";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { player } from "../index.ts";
import { g, helpers } from "../../util/index.ts";
import { DEFAULT_LEVEL } from "../../../common/budgetLevels.ts";
import { last } from "../../../common/utils.ts";
import skills from "./skills.ts";
import {
	addLogDay,
	LOG_KEYS,
	newRatingsLog,
} from "../../../common/ratingsLog.ts";
import type {
	PlayerSalaryRow,
	Player,
	NonEmptyArray,
	PlayerFiltered,
	PlayerSeasonType,
	PlayerStatMax,
} from "../../../common/types.ts";

let p: Player;
beforeAll(async () => {
	resetG();
	g.setWithoutSavingToDB("season", 2011);
	p = {
		pid: 0,
		...player.generate(PLAYER.UNDRAFTED, 19, 2011, false, DEFAULT_LEVEL),
	};
	p.tid = 4;
	g.setWithoutSavingToDB("season", 2012);
	p.contractDemand!.exp = g.get("season") + 1;
	await resetCache({
		players: [p],
	});
	player.addStatsRow(p, g.get("season"), false);
	player.addStatsRow(p, g.get("season"), true);
	player.addStatsRow(p, g.get("season"), false);
	const stats = p.stats;
	stats[0]!.gp = 5;
	stats[0]!.fg = 20;
	stats[1]!.gp = 3;
	stats[1]!.fg = 30;
	stats[2]!.season = 2013;
	stats[2]!.tid = 0;
	stats[2]!.gp = 8;
	stats[2]!.fg = 56;
	await player.develop(p, 0);

	player.addRatingsRow(p);
	await player.develop(p, 0);

	player.addRatingsRow(p);
	assert(p.ratings[2]);
	p.ratings[2].season = 2013;
	await player.develop(p, 0);

	player.addRatingsRow(p);
	assert(p.ratings[3]);
	p.ratings[3].season = 2014;
	await player.develop(p, 0);
});

test("return requested info if tid/season match", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg", "fgp", "per"],
		tid: 4,
		season: 2012,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.tid, 4);
	assert.strictEqual(pf.awards.length, 0);
	assert.strictEqual(pf.ratings.season, 2012);
	assert.strictEqual(typeof pf.ratings.ovr, "number");
	assert.strictEqual(Object.keys(pf.ratings).length, 2);
	assert.strictEqual(pf.stats.season, 2012);
	assert.strictEqual(pf.stats.tid, 4);
	assert.strictEqual(typeof pf.stats.fg, "number");
	assert.strictEqual(typeof pf.stats.fgp, "number");
	assert.strictEqual(typeof pf.stats.per, "number");
	assert.strictEqual(Object.keys(pf.stats).length, 6);
	assert(!Object.hasOwn(pf, "careerStats"));
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("return requested info if tid/season match for an array of player objects", async () => {
	const pfs = await player.formatAll([p, p], {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg", "fgp", "per"],
		tid: 4,
		season: 2012,
	});

	assert.strictEqual(pfs.length, 2);

	for (const pf of pfs) {
		assert.strictEqual(pf.tid, 4);
		assert.strictEqual(pf.awards.length, 0);
		assert.strictEqual(pf.ratings.season, 2012);
		assert.strictEqual(typeof pf.ratings.ovr, "number");
		assert.strictEqual(Object.keys(pf.ratings).length, 2);
		assert.strictEqual(pf.stats.season, 2012);
		assert.strictEqual(pf.stats.tid, 4);
		assert.strictEqual(typeof pf.stats.fg, "number");
		assert.strictEqual(typeof pf.stats.fgp, "number");
		assert.strictEqual(typeof pf.stats.per, "number");
		assert.strictEqual(Object.keys(pf.stats).length, 6);
		assert(!Object.hasOwn(pf, "careerStats"));
		assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
	}
});

test("return requested info if tid/season match, even when no attrs requested", async () => {
	const pf = await player.format(p, {
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg", "fgp", "per"],
		tid: 4,
		season: 2012,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.ratings.season, 2012);
	assert.strictEqual(typeof pf.ratings.ovr, "number");
	assert.strictEqual(Object.keys(pf.ratings).length, 2);
	assert.strictEqual(pf.stats.season, 2012);
	assert.strictEqual(pf.stats.tid, 4);
	assert.strictEqual(typeof pf.stats.fg, "number");
	assert.strictEqual(typeof pf.stats.fgp, "number");
	assert.strictEqual(typeof pf.stats.per, "number");
	assert.strictEqual(Object.keys(pf.stats).length, 6);
	assert(!Object.hasOwn(pf, "careerStats"));
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("return requested info if tid/season match, even when no ratings requested", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		stats: ["season", "tid", "fg", "fgp", "per"],
		tid: 4,
		season: 2012,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.tid, 4);
	assert.strictEqual(pf.awards.length, 0);
	assert(!Object.hasOwn(pf, "ratings"));
	assert.strictEqual(pf.stats.season, 2012);
	assert.strictEqual(pf.stats.tid, 4);
	assert.strictEqual(typeof pf.stats.fg, "number");
	assert.strictEqual(typeof pf.stats.fgp, "number");
	assert.strictEqual(typeof pf.stats.per, "number");
	assert.strictEqual(Object.keys(pf.stats).length, 6);
	assert(!Object.hasOwn(pf, "careerStats"));
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("return requested info if tid/season match, even when no stats requested", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		tid: 4,
		season: 2012,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.tid, 4);
	assert.strictEqual(pf.awards.length, 0);
	assert.strictEqual(pf.ratings.season, 2012);
	assert.strictEqual(typeof pf.ratings.ovr, "number");
	assert.strictEqual(Object.keys(pf.ratings).length, 2);
	assert(!Object.hasOwn(pf, "stats"));
	assert(!Object.hasOwn(pf, "careerStats"));
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("return undefined if tid does not match any on record", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg", "fgp", "per"],
		tid: 5,
		season: 2012,
	});
	assert.strictEqual(pf, undefined);
});

test("return undefined if season does not match any on record", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "abbrev", "fg", "fgp", "per"],
		tid: 4,
		season: 2014,
	});
	assert.strictEqual(pf, undefined);
});
test('return season totals is options.statType is "totals", and per-game averages otherwise', async () => {
	let pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 4,
		season: 2012,
		statType: "totals",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.gp, 5);
	assert.strictEqual(pf.stats.fg, 20);
	pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 4,
		season: 2012,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.gp, 5);
	assert.strictEqual(pf.stats.fg, 4);
});

test("return regular season and playoff stats if options.seasonType includes both", async () => {
	const pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 4,
		season: 2012,
		seasonType: ["regularSeason", "playoffs"],
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.length, 2);
	assert(pf.stats[0]);
	assert(pf.stats[1]);
	assert.strictEqual(pf.stats[0].playoffs, false);
	assert.strictEqual(pf.stats[0].gp, 5);
	assert.strictEqual(pf.stats[0].fg, 4);
	assert.strictEqual(pf.stats[1].playoffs, true);
	assert.strictEqual(pf.stats[1].gp, 3);
	assert.strictEqual(pf.stats[1].fg, 10);
});

test("not return undefined with options.showNoStats even if tid does not match any on record", async () => {
	const pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 5,
		season: 2012,
		showNoStats: true,
	});
	assert.strictEqual(typeof pf, "object");
});

test("not return undefined with options.showNoStats if season does not match any on record", async () => {
	const pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 4,
		season: 2015,
		showNoStats: true,
	});
	assert.strictEqual(typeof pf, "object");
});

test("not return undefined with options.showRookies if the player was drafted this season", async () => {
	g.setWithoutSavingToDB("season", 2011);
	let pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 5,
		season: 2011,
		showRookies: true,
	});
	assert.strictEqual(typeof pf, "object");
	g.setWithoutSavingToDB("season", 2012);
	pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 5,
		season: 2011,
		showRookies: true,
	});
	assert.strictEqual(pf, undefined);
});

test("fuzz ratings if options.fuzz is true", async () => {
	let pf = await player.format(p, {
		ratings: ["ovr"],
		tid: 4,
		season: 2012,
		fuzz: false,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert(p.ratings[1]);

	assert.strictEqual(pf.ratings.ovr, p.ratings[1].ovr);
	pf = await player.format(p, {
		ratings: ["ovr"],
		tid: 4,
		season: 2012,
		fuzz: true,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	// This will break if ovr + fuzz is over 100 (should check bounds), but that never happens in practice
	assert.strictEqual(
		pf.ratings.ovr,
		Math.round(p.ratings[1].ovr + p.ratings[1].fuzz),
	);
});

test("daily: the season's ratings day by day, shown as the row is", async () => {
	const q = helpers.deepCopy(p);
	// (Rows 2011-2014: the season's day by day goes on its row.)
	const row = q.ratings.findLast((r) => r.season === 2012)!;
	// Strong enough for skills, which go by the row's fuzz.
	for (const key of ["hgt", "stre", "jmp", "ins", "dnk", "reb", "diq"]) {
		(row as any)[key] = 90;
	}
	row.skills = skills(row);
	assert.isNotEmpty(row.skills);
	const log = newRatingsLog({ ...row, spd: row.spd - 3, ovr: row.ovr - 2 });
	addLogDay(log, 4, [[LOG_KEYS.indexOf("spd"), row.spd - 1]]);
	addLogDay(log, 9, [
		[LOG_KEYS.indexOf("spd"), row.spd],
		[LOG_KEYS.indexOf("ovr"), row.ovr],
	]);
	log.regular = 90;
	q.ratingsLog = { 2012: log };

	const fuzzed = (value: number) => player.fuzzRating(value, row.fuzz);
	const pf = await player.format(q, {
		ratings: ["season", "ovr", "spd", "daily"],
		fuzz: true,
	});
	const rows = pf!.ratings as any[];
	assert.isUndefined(rows[0].daily);
	const daily = rows[1].daily;
	assert.strictEqual(daily.regular, 90);
	assert.strictEqual(daily.open.ratings.spd, fuzzed(row.spd - 3));
	assert.strictEqual(daily.open.ratings.ovr, fuzzed(row.ovr - 2));
	// (Height is never fuzzed, on the row or here.)
	assert.strictEqual(daily.open.ratings.hgt, row.hgt);
	assert.deepStrictEqual(
		daily.days.map((day: any) => [day.day, day.ratings.spd, day.ratings.ovr]),
		[
			[4, fuzzed(row.spd - 1), fuzzed(row.ovr - 2)],
			[9, fuzzed(row.spd), fuzzed(row.ovr)],
		],
	);
	// The last day is the row as it is.
	assert.strictEqual(daily.days[1].ratings.spd, rows[1].spd);
	assert.strictEqual(daily.days[1].ratings.ovr, rows[1].ovr);
	assert.deepStrictEqual(daily.days[1].skills, row.skills);
	assert.isUndefined(rows[2].daily);

	// On the tens digit where the row is.
	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	try {
		const coarse = await player.format(q, {
			ratings: ["season", "ovr", "daily"],
			fuzz: true,
			season: 2012,
		});
		const coarseRow = coarse!.ratings as any;
		// (Its last shown day, or opening night if none moved what's shown.)
		const lastShown = last(coarseRow.daily.days) ?? coarseRow.daily.open;
		assert.strictEqual((lastShown as any).ratings.ovr, coarseRow.ovr);
		assert.strictEqual(
			coarseRow.daily.open.ratings.ovr,
			Math.floor(fuzzed(row.ovr - 2) / 10),
		);

		// A day only its ones digits moved is no day there.
		row.spd = 62;
		const spd = LOG_KEYS.indexOf("spd");
		const ones = newRatingsLog({ ...row, spd: 51 });
		addLogDay(ones, 3, [[spd, 53]]);
		addLogDay(ones, 6, [[spd, 61]]);
		addLogDay(ones, 8, [[spd, 62]]);
		q.ratingsLog = { 2012: ones };
		const days = async () => {
			const out = await player.format(q, {
				ratings: ["daily"],
				fuzz: false,
				season: 2012,
			});
			return (out!.ratings as any).daily.days.map((day: any) => [
				day.day,
				day.ratings.spd,
			]);
		};
		assert.deepStrictEqual(await days(), [[6, 6]]);
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
		assert.deepStrictEqual(await days(), [
			[3, 53],
			[6, 61],
			[8, 62],
		]);
	} finally {
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
	}
});

test("return stats from previous season if options.oldStats is true and current season has no stats record", async () => {
	g.setWithoutSavingToDB("season", 2013);
	let pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 0,
		season: 2013,
		oldStats: true,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.gp, 8);
	assert.strictEqual(pf.stats.fg, 7);
	pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 0,
		season: 2014,
		oldStats: false,
	});
	assert.strictEqual(pf, undefined);
	g.setWithoutSavingToDB("season", 2014);
	pf = await player.format(p, {
		stats: ["gp", "fg"],
		tid: 0,
		season: 2014,
		oldStats: true,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.gp, 8);
	assert.strictEqual(pf.stats.fg, 7);
	g.setWithoutSavingToDB("season", 2012);
});

test("return stats and ratings from all seasons and teams if no season or team is specified", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg"],
		statType: "totals",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert(pf.ratings[0]);
	assert(pf.ratings[1]);
	assert(pf.ratings[2]);
	assert(pf.stats[0]);
	assert(pf.stats[1]);
	assert.strictEqual(pf.tid, 4);
	assert.strictEqual(pf.awards.length, 0);
	assert.strictEqual(pf.ratings[0].season, 2011);
	assert.strictEqual(typeof pf.ratings[0].ovr, "number");
	assert.strictEqual(pf.ratings[1].season, 2012);
	assert.strictEqual(typeof pf.ratings[1].ovr, "number");
	assert.strictEqual(pf.ratings[2].season, 2013);
	assert.strictEqual(typeof pf.ratings[2].ovr, "number");
	assert.strictEqual(pf.stats[0].season, 2012);
	assert.strictEqual(pf.stats[0].tid, 4);
	assert.strictEqual(pf.stats[0].fg, 20);
	assert.strictEqual(pf.stats[1].season, 2013);
	assert.strictEqual(pf.stats[1].tid, 0);
	assert.strictEqual(pf.stats[1].fg, 56);
	assert.strictEqual(pf.careerStats.fg, 76);
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("return stats and ratings from all seasons with a specific team if no season is specified but a team is", async () => {
	const pf = await player.format(p, {
		attrs: ["tid", "awards"],
		ratings: ["season", "ovr"],
		stats: ["season", "tid", "fg"],
		tid: 4,
		statType: "totals",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert(pf.ratings[0]);
	assert(pf.stats[0]);
	assert.strictEqual(pf.tid, 4);
	assert.strictEqual(pf.awards.length, 0);
	assert.strictEqual(pf.ratings[0].season, 2012);
	assert.strictEqual(typeof pf.ratings[0].ovr, "number");
	assert.strictEqual(pf.ratings.length, 1);
	assert.strictEqual(pf.stats[0].season, 2012);
	assert.strictEqual(pf.stats[0].tid, 4);
	assert.strictEqual(pf.stats[0].fg, 20);
	assert.strictEqual(pf.stats.length, 1);
	assert.strictEqual(pf.careerStats.fg, 20);
	assert(!Object.hasOwn(pf, "careerStatsPlayoffs"));
});

test("mergeStats combines stats from multiple teams in the same season", async () => {
	const p2 = helpers.deepCopy(p);
	p2.stats[1]!.playoffs = false;
	p2.stats[1]!.tid = 20;

	const pf = await player.format(p2, {
		attrs: ["tid"],
		stats: ["season", "fg", "tid"],
		season: 2012,
		mergeStats: "totOnly",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.tid, 20);
	assert.strictEqual(pf.stats.fg, (30 + 20) / 8);
});

test("mergeStats combines stats from multiple teams in the same season, for multiple seasons", async () => {
	const p2 = helpers.deepCopy(p);
	p2.stats[1]!.playoffs = false;
	p2.stats[1]!.tid = 20;

	const pf = await player.format(p2, {
		attrs: ["tid"],
		stats: ["season", "fg", "tid"],
		mergeStats: "totOnly",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.length, 2);
	assert(pf.stats[0]);
	assert(pf.stats[1]);
	assert.strictEqual(pf.stats[0].tid, 20);
	assert.strictEqual(pf.stats[0].fg, (30 + 20) / 8);
	assert.strictEqual(pf.stats[1].fg, 56 / 8);
});

test("mergeStats totAndTeams results ", async () => {
	const p2 = helpers.deepCopy(p);
	p2.stats[1]!.playoffs = false;
	p2.stats[1]!.tid = 20;

	const pf = await player.format(p2, {
		attrs: ["tid"],
		stats: ["season", "fg", "tid"],
		ratings: ["season", "tid"],
		mergeStats: "totAndTeams",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.strictEqual(pf.stats.length, 4);
	assert(pf.stats[0]);
	assert(pf.stats[1]);
	assert(pf.stats[2]);
	assert(pf.stats[3]);

	assert.strictEqual(pf.stats[0].tid, 4);
	assert.strictEqual(pf.stats[1].tid, 20);
	assert.strictEqual(pf.stats[2].tid, PLAYER.TOT);
	assert.strictEqual(pf.stats[3].tid, 0);

	assert.strictEqual(pf.stats[0].season, 2012);
	assert.strictEqual(pf.stats[1].season, 2012);
	assert.strictEqual(pf.stats[2].season, 2012);
	assert.strictEqual(pf.stats[3].season, 2013);

	assert.strictEqual(pf.stats[0].fg, 20 / 5);
	assert.strictEqual(pf.stats[1].fg, 30 / 3);
	assert.strictEqual(pf.stats[2].fg, 50 / 8);
	assert.strictEqual(pf.stats[3].fg, 56 / 8);

	assert.strictEqual(pf.stats[0].hasTot, true);
	assert.strictEqual(pf.stats[1].hasTot, true);
	assert.strictEqual(pf.stats[2].hasTot, undefined);
	assert.strictEqual(pf.stats[3].hasTot, undefined);

	assert.deepStrictEqual(pf.ratings, [
		{
			season: 2011,
			tid: undefined,
		},
		{
			season: 2012,
			tid: 20,
		},
		{
			season: 2013,
			tid: 0,
		},
		{
			season: 2014,
			tid: undefined,
		},
	]);
});

test("mergeStats totOnly when first row has >0 GP and second has 0 GP", async () => {
	const p2 = helpers.deepCopy(p);
	p2.stats[1]!.playoffs = false;
	p2.stats[1]!.tid = 20;
	p2.stats[1]!.gp = 0;
	p2.stats[1]!.fg = 0;

	const pf = await player.format(p2, {
		stats: ["gp", "tid"],
		season: 2012,
		mergeStats: "totOnly",
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	// There was a bug where this returned 0, even though it should be 5 GP from the first season
	assert.strictEqual(pf.stats.gp, 5);
	assert.strictEqual(pf.stats.tid, 4);
});

test("careerStats works when player has no stats rows", async () => {
	const p = {
		pid: 0,
		...player.generate(PLAYER.UNDRAFTED, 19, 2011, false, DEFAULT_LEVEL),
	};
	const pf = await player.format(p, {
		stats: ["gp", "playoffs", "bpm"],
	});

	assert.deepStrictEqual(pf, {
		stats: [],
		careerStats: { gp: 0, playoffs: false, bpm: 0 },
	});
});

test("careerStatsByTeam sums stats for each team, in order of each team's first season", async () => {
	const pf = await player.format(p, {
		stats: ["gp", "fg"],
		seasonType: ["regularSeason", "playoffs", "combined"],
		statType: "totals",
		careerStatsByTeam: true,
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	assert.deepStrictEqual(
		pf.careerStatsByTeam.regularSeason.map(({ tid, numSeasons, stats }) => ({
			tid,
			numSeasons,
			gp: stats.gp,
			fg: stats.fg,
		})),
		[
			{ tid: 4, numSeasons: 1, gp: 5, fg: 20 },
			{ tid: 0, numSeasons: 1, gp: 8, fg: 56 },
		],
	);
	assert.deepStrictEqual(
		pf.careerStatsByTeam.playoffs.map(({ tid, stats }) => ({
			tid,
			gp: stats.gp,
			fg: stats.fg,
		})),
		[{ tid: 4, gp: 3, fg: 30 }],
	);

	// Combined includes both regular season and playoffs
	assert.deepStrictEqual(
		pf.careerStatsByTeam.combined.map(({ tid, stats }) => ({
			tid,
			gp: stats.gp,
			fg: stats.fg,
		})),
		[
			{ tid: 4, gp: 8, fg: 50 },
			{ tid: 0, gp: 8, fg: 56 },
		],
	);
});

test("careerStatsScaled scales totals to a full season, but not rates", async () => {
	const pf = await player.format(p, {
		stats: ["gp", "fg", "fgMax"],
		seasonType: ["regularSeason", "playoffs"],
		statType: "totals",
		careerStatsScaled: {
			test: { gamesStats: ["gp"], fullSeasonGames: 26 },
		},
	});

	if (!pf) {
		throw new Error("Missing player");
	}

	// 13 GP in the regular season, so everything is doubled
	const regularSeason = pf.careerStatsScaled.test.regularSeason;
	assert.strictEqual(regularSeason.gp, 26);
	assert.strictEqual(regularSeason.fg, 152);
	assert.deepStrictEqual(regularSeason.fgMax, pf.careerStats.fgMax);

	// 3 GP in the playoffs, and whole number totals are rounded
	const playoffs = pf.careerStatsScaled.test.playoffs;
	assert.strictEqual(playoffs.gp, 26);
	assert.strictEqual(playoffs.fg, 260);

	// Per game stats are the same as without scaling
	const pfPerGame = await player.format(p, {
		stats: ["fg"],
		careerStatsScaled: {
			test: { gamesStats: ["gp"], fullSeasonGames: 26 },
		},
	});
	assert.strictEqual(
		pfPerGame?.careerStatsScaled.test.regularSeason.fg,
		pfPerGame?.careerStats.fg,
	);
});

describe("TypeScript", () => {
	test("Returns attrs, ratings, and stats as objects for a single season", async () => {
		const players = await player.formatAll([p], {
			attrs: ["tid", "awards"],
			ratings: ["season", "ovr"],
			stats: ["season", "tid", "fg", "fgp", "per"],
			tid: 4,
			season: 2012,
		});

		const pf = await player.format(p, {
			attrs: ["tid", "awards"],
			ratings: ["season", "ovr"],
			stats: ["season", "tid", "fg", "fgp", "per"],
			tid: 4,
			season: 2012,
		});

		typeAssert<
			IsExact<(typeof players)[number], Exclude<typeof pf, undefined>>
		>(true);

		typeAssert<
			IsExact<
				(typeof players)[number],
				{
					tid: number;
					awards: Player["awards"];
					ratings: {
						season: number;
						ovr: number;
					};
					stats: {
						season: number;
						tid: number;
						fg: number | undefined;
						fgp: number | undefined;
						per: number | undefined;
						playoffs: boolean;
						hasTot?: true;
					};
				}
			>
		>(true);
	});

	test("Returns just attrs", async () => {
		const pf = await player.format(p, {
			attrs: ["tid", "awards"],
			season: 2012,
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					tid: number;
					awards: Player["awards"];
				}
			>
		>(true);
	});

	test("Returns arrays and careerStats when no season is supplied", async () => {
		const pf = await player.format(p, {
			attrs: ["tid"],
			ratings: ["season", "ovr"],
			stats: ["season", "fg"],
		});

		type StatsRow = {
			season: number;
			fg: number | undefined;
			playoffs: boolean;
			hasTot?: true;
		};

		type CareerStatsRow = {
			season: number;
			fg: number | undefined;
			playoffs: false;
			hasTot?: true;
		};

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					tid: number;
					ratings: NonEmptyArray<{
						season: number;
						ovr: number;
					}>;
					stats: StatsRow[];
					careerStats: CareerStatsRow;
				}
			>
		>(true);
	});

	test("Returns stats array and no careerStats for a single season with both playoffs and regular season", async () => {
		const pf = await player.format(p, {
			stats: ["gp", "fg"],
			tid: 4,
			season: 2012,
			seasonType: ["regularSeason", "playoffs"],
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					stats: {
						gp: number | undefined;
						fg: number | undefined;
						playoffs: boolean;
						hasTot?: true;
					}[];
				}
			>
		>(true);
	});

	test("Returns stats object for a single season with only playoffs", async () => {
		const pf = await player.format(p, {
			stats: ["gp"],
			season: 2012,
			seasonType: "playoffs",
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					stats: {
						gp: number | undefined;
						playoffs: boolean;
						hasTot?: true;
					};
				}
			>
		>(true);
	});

	test("Returns careerStats and careerStatsPlayoffs when no season is supplied and seasonType includes regular season and playoffs", async () => {
		const pf = await player.format(p, {
			stats: ["gp"],
			seasonType: ["regularSeason", "playoffs"],
		});

		type StatsRow = {
			gp: number | undefined;
			playoffs: boolean;
			hasTot?: true;
		};

		type CareerStatsRow<PlayoffsValue> = {
			gp: number | undefined;
			playoffs: PlayoffsValue;
			hasTot?: true;
		};

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					stats: StatsRow[];
					careerStats: CareerStatsRow<false>;
					careerStatsPlayoffs: CareerStatsRow<true>;
				}
			>
		>(true);
	});

	test("Returns object or array, and optional careerStats, when season and seasonType are not known statically", async () => {
		// Functions rather than constants, otherwise TypeScript narrows the types
		const getSeason = (): number | undefined => 2012;
		const getSeasonType = (): PlayerSeasonType => "regularSeason";
		const pf = await player.format(p, {
			ratings: ["ovr"],
			stats: ["gp"],
			season: getSeason(),
			seasonType: getSeasonType(),
		});

		type StatsRow = {
			gp: number | undefined;
			playoffs: boolean | "combined";
			hasTot?: true;
		};

		type CareerStatsRow<PlayoffsValue> = {
			gp: number | undefined;
			playoffs: PlayoffsValue;
			hasTot?: true;
		};

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["ratings"],
				{ ovr: number } | NonEmptyArray<{ ovr: number }>
			>
		>(true);
		typeAssert<
			IsExact<Exclude<typeof pf, undefined>["stats"], StatsRow | StatsRow[]>
		>(true);
		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["careerStats"],
				CareerStatsRow<false> | undefined
			>
		>(true);
		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["careerStatsPlayoffs"],
				CareerStatsRow<true> | undefined
			>
		>(true);
		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["careerStatsCombined"],
				CareerStatsRow<"combined"> | undefined
			>
		>(true);
	});

	test("Returns stats object for a single season when seasonType is a single value not known statically", async () => {
		const getSeasonType = (): PlayerSeasonType => "regularSeason";
		const pf = await player.format(p, {
			stats: ["gp"],
			season: 2012,
			seasonType: getSeasonType(),
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["stats"],
				{
					gp: number | undefined;
					playoffs: boolean | "combined";
					hasTot?: true;
				}
			>
		>(true);
	});

	test("Returns stats array for a single season when seasonType is an array, even with one value", async () => {
		const pf = await player.format(p, {
			stats: ["gp"],
			tid: 4,
			season: 2012,
			seasonType: ["regularSeason"],
		});

		assert(Array.isArray(pf?.stats));

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["stats"],
				{
					gp: number | undefined;
					playoffs: boolean;
					hasTot?: true;
				}[]
			>
		>(true);
	});

	test("Derived and overridden attrs have the correct types", async () => {
		const pf = await player.format(p, {
			attrs: [
				"name",
				"age",
				"hof",
				"diedYear",
				"note",
				"untradable",
				"salaries",
			],
			season: 2012,
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					name: string;
					age: number;
					hof: boolean;
					diedYear: number | null;
					note: string | undefined;
					untradable: boolean;
					untradableMsg?: string;
					salaries: PlayerSalaryRow[];
				}
			>
		>(true);
	});

	test("Stats from different sports have the correct types", async () => {
		const pf = await player.format(p, {
			stats: ["keyStats", "a", "ptsMax", "abbrev", "jerseyNumber"],
			tid: 4,
			season: 2012,
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["stats"],
				{
					// String in baseball/football/hockey
					keyStats: string;

					// Array in baseball (byPos), number in hockey (or undefined if missing)
					a: number | undefined | (number | undefined)[];

					ptsMax: PlayerStatMax;
					abbrev: string;
					jerseyNumber: string | undefined;
					playoffs: boolean;
					hasTot?: true;
				}
			>
		>(true);
	});

	test("Invalid attrs, ratings, and stats are errors", () => {
		// Not called, just type checked
		const f = async () => {
			await player.format(p, {
				// @ts-expect-error
				attrs: ["notAnAttr"],
			});
			await player.format(p, {
				// @ts-expect-error
				ratings: ["notARating"],
			});
			await player.format(p, {
				// @ts-expect-error
				stats: ["notAStat"],
			});
		};
		assert.strictEqual(typeof f, "function");
	});

	test("contract.exp may be undefined with seasonRange and no season", async () => {
		const pf = await player.format(p, {
			attrs: ["contract"],
			seasonRange: [2011, 2012],
		});
		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>["contract"]["exp"],
				number | undefined
			>
		>(true);

		const pf2 = await player.format(p, {
			attrs: ["contract"],
			season: 2012,
			seasonRange: [2011, 2012],
		});
		typeAssert<
			IsExact<Exclude<typeof pf2, undefined>["contract"]["exp"], number>
		>(true);
	});

	test("Single season stats may be undefined with showRookies unless showNoStats is also set", async () => {
		type StatsRow = {
			gp: number | undefined;
			playoffs: boolean;
			hasTot?: true;
		};

		const pf = await player.format(p, {
			stats: ["gp"],
			season: 2012,
			showRookies: true,
		});
		typeAssert<
			IsExact<Exclude<typeof pf, undefined>["stats"], StatsRow | undefined>
		>(true);

		// showNoStats adds an empty row, which has no playoffs value
		const pf2 = await player.format(p, {
			stats: ["gp"],
			season: 2012,
			showRookies: true,
			showNoStats: true,
		});
		typeAssert<
			IsExact<
				Exclude<typeof pf2, undefined>["stats"],
				{
					gp: number | undefined;
					playoffs: boolean | undefined;
					hasTot?: true;
				}
			>
		>(true);
	});

	test("combined stats", async () => {
		const pf = await player.format(p, {
			stats: ["gp"],
			seasonType: ["regularSeason", "combined"],
		});

		// playoffs in career stats matches the rows being summed, rather than being a sum itself
		assert.strictEqual(pf?.careerStats.playoffs, false);
		assert.strictEqual(pf?.careerStatsCombined.playoffs, "combined");

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				{
					stats: {
						gp: number | undefined;
						playoffs: boolean | "combined";
						hasTot?: true;
					}[];
					careerStats: {
						gp: number | undefined;
						playoffs: false;
						hasTot?: true;
					};
					careerStatsCombined: {
						gp: number | undefined;
						playoffs: "combined";
						hasTot?: true;
					};
				}
			>
		>(true);
	});

	test("PlayerFiltered matches player.formatAll output", async () => {
		const pf = await player.format(p, {
			attrs: ["pid", "name"],
			ratings: ["ovr"],
			stats: ["gp"],
			season: 2012,
		});

		typeAssert<
			IsExact<
				Exclude<typeof pf, undefined>,
				PlayerFiltered<{
					attrs: ["pid", "name"];
					ratings: ["ovr"];
					stats: ["gp"];
					season: number;
				}>
			>
		>(true);
	});

	test("Ratings array is never empty, so the last row is always defined", async () => {
		const pf = await player.format(p, {
			ratings: ["season", "ovr"],
		});

		if (!pf) {
			throw new Error("Missing player");
		}

		const lastRatings = last(pf.ratings);
		typeAssert<IsExact<typeof lastRatings, { season: number; ovr: number }>>(
			true,
		);
	});

	test("Empty ratings array is the same as not requesting ratings", async () => {
		const pf = await player.format(p, {
			attrs: ["pid"],
			ratings: [],
			season: 2012,
		});

		assert(pf);
		assert(!Object.hasOwn(pf, "ratings"));

		typeAssert<IsExact<Exclude<typeof pf, undefined>, { pid: number }>>(true);
	});
});

test("hideRatingsOnesDigit floors ratings to the tens digit (display only)", async () => {
	const opts = {
		ratings: ["season", "ovr", "pot", "stre"],
		season: 2012,
	} as const;

	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
	const full = await player.format(p, opts);

	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	const coarse = await player.format(p, opts);
	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);

	if (!full || !coarse) {
		throw new Error("Missing player");
	}

	// ovr/pot/attributes are floored to the tens digit; season is untouched.
	assert.strictEqual(coarse.ratings.ovr, Math.floor(full.ratings.ovr / 10));
	assert.strictEqual(coarse.ratings.pot, Math.floor(full.ratings.pot / 10));
	assert.strictEqual(coarse.ratings.stre, Math.floor(full.ratings.stre / 10));
	assert.strictEqual(coarse.ratings.season, 2012);
});

// The rounding is for screens. Team overalls, league-wide ranks and any other
// arithmetic have to see the real ratings - a team ovr built from 0-10 inputs is
// meaningless, and ranking on them puts a third of the league in a tie.
test("coarsenRatings: false opts out of the display rounding", async () => {
	const opts = {
		ratings: ["season", "ovr", "pot", "stre"],
		season: 2012,
	} as const;

	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
	const full = await player.format(p, opts);

	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	const optedOut = await player.format(p, {
		...opts,
		coarsenRatings: false,
	});
	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);

	if (!full || !optedOut) {
		throw new Error("Missing player");
	}

	assert.deepStrictEqual(optedOut.ratings, full.ratings);
});

// Scouting a draft class is the one place the tens digit really matters, so
// there's an option to let prospects keep their exact ratings. It ends the
// moment they're drafted - the exemption is keyed on the player's CURRENT tid,
// not on whether he was a prospect at the time.
describe("hideRatingsOnesDigitExceptProspects", () => {
	const opts = {
		ratings: ["season", "ovr", "pot", "stre"],
		season: 2012,
	} as const;

	const readBack = async (tid: number, exceptProspects: boolean) => {
		const original = p.tid;
		p.tid = tid;
		g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
		g.setWithoutSavingToDB(
			"hideRatingsOnesDigitExceptProspects",
			exceptProspects,
		);
		const out = await player.format(p, opts);
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
		g.setWithoutSavingToDB("hideRatingsOnesDigitExceptProspects", false);
		p.tid = original;
		if (!out) {
			throw new Error("Missing player");
		}
		return out;
	};

	const trueRatings = async () => {
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
		const out = await player.format(p, opts);
		if (!out) {
			throw new Error("Missing player");
		}
		return out.ratings;
	};

	test("an undrafted prospect keeps his exact ratings", async () => {
		const full = await trueRatings();
		const prospect = await readBack(PLAYER.UNDRAFTED, true);
		assert.deepStrictEqual(prospect.ratings, full);
	});

	test("the same player on a team does not", async () => {
		const full = await trueRatings();
		const drafted = await readBack(4, true);
		assert.strictEqual(drafted.ratings.ovr, Math.floor(full.ovr / 10));
	});

	test("a free agent is not a prospect", async () => {
		const full = await trueRatings();
		const freeAgent = await readBack(PLAYER.FREE_AGENT, true);
		assert.strictEqual(freeAgent.ratings.ovr, Math.floor(full.ovr / 10));
	});

	// Not because he counts as a prospect, but because hiding the ones digit is
	// there to keep a decision hard, and there is no decision left to make about
	// a retired player. So wherever he is read - his own page, an old team's
	// roster, any list - his ratings are exact, with the prospects option on or
	// off. (A table sorts his row by the decade it would have shown: see
	// DataTable's coarseExempt.)
	test("a retired player keeps his exact ratings everywhere", async () => {
		const full = await trueRatings();
		for (const exceptProspects of [true, false]) {
			const retired = await readBack(PLAYER.RETIRED, exceptProspects);
			assert.deepStrictEqual(retired.ratings, full);
		}
	});

	// The "At Draft" columns come off the `draft` attr, a separate branch from
	// the ratings rows - and they are half of what Draft History shows, which is
	// the page this mix was reported on.
	test("his At Draft ovr/pot follow the same rule", async () => {
		const original = p.tid;
		p.tid = PLAYER.RETIRED;
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
		const full = await player.format(p, { attrs: ["draft"] });
		g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
		const shown = await player.format(p, { attrs: ["draft"] });
		p.tid = 4;
		const active = await player.format(p, { attrs: ["draft"] });
		g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
		p.tid = original;
		if (!full || !shown || !active) {
			throw new Error("Missing player");
		}
		assert.strictEqual(shown.draft.ovr, full.draft.ovr);
		assert.strictEqual(shown.draft.pot, full.draft.pot);
		assert.strictEqual(active.draft.ovr, Math.floor(full.draft.ovr / 10));
		assert.strictEqual(active.draft.pot, Math.floor(full.draft.pot / 10));
	});

	// With the option off, coarse ratings mean coarse ratings for everyone.
	test("the option off leaves prospects coarse", async () => {
		const full = await trueRatings();
		const prospect = await readBack(PLAYER.UNDRAFTED, false);
		assert.strictEqual(prospect.ratings.ovr, Math.floor(full.ovr / 10));
	});
});

// ovrs/pots come out of fuzzOvrs as a per-position map, and the coarsening loop
// used to skip anything that wasn't a plain number - so these went to the UI
// (the Depth chart, the ratings CSV) at full resolution.
test("hideRatingsOnesDigit rounds per-position ratings maps too", async () => {
	const opts = { ratings: ["ovr", "ovrs"], season: 2012 } as const;

	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);
	const full = await player.format(p, opts);

	g.setWithoutSavingToDB("hideRatingsOnesDigit", true);
	const coarse = await player.format(p, opts);
	g.setWithoutSavingToDB("hideRatingsOnesDigit", false);

	if (!full || !coarse) {
		throw new Error("Missing player");
	}

	// Only meaningful in a sport that has them; where it doesn't, this just
	// asserts nothing blew up.
	if (full.ratings.ovrs) {
		const fullOvrs: Record<string, number> = full.ratings.ovrs;
		const coarseOvrs: Record<string, number> = coarse.ratings.ovrs;
		for (const pos of Object.keys(fullOvrs)) {
			assert.strictEqual(
				coarseOvrs[pos],
				Math.floor(fullOvrs[pos]! / 10),
				`ovrs.${pos} was not rounded`,
			);
		}
	}
	assert.strictEqual(coarse.ratings.ovr, Math.floor(full.ratings.ovr / 10));
});

test("salaries only include what was paid of a contract that ended early during the season with no team owing the rest", async () => {
	const season = g.get("season");
	const prevPhase = g.get("phase");
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);

	const p2: Player = {
		...p,
		pid: 1,
		tid: 4,
		contractDemand: undefined,
		contracts: [
			// Replaced by a new contract during the season
			{
				type: "unknown",
				start: season,
				amounts: [1000],
				payments: [{ season, tid: 4, amount: 100 }],
				endedEarly: { season, phase: PHASE.REGULAR_SEASON },
			},
			{
				type: "unknown",
				start: season,
				amounts: [2000, 2000],
				payments: [],
			},
		],
	};

	const pf = await player.format(p2, {
		attrs: ["salaries", "salariesTotal"],
	});
	g.setWithoutSavingToDB("phase", prevPhase);

	assert.deepStrictEqual(
		pf!.salaries.map((row) => [row.season, row.amount]),
		[
			[season, 0.1],
			[season, 2],
			[season + 1, 2],
		],
	);
	assert.strictEqual(pf!.salariesTotal, 4.1);
});
