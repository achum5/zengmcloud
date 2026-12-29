import { assert, test } from "vitest";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import { mockIDBLeague, resetCache, resetG } from "../../../test/helpers.ts";
import {
	COLLEGE_GID_MIN,
	isCollegeGid,
	schoolTid,
} from "../../../common/college.ts";
import type { CollegeScheduleGame } from "../../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { READERS, TAPE_PLAYS } from "../../../common/scoutTape.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { nightlyRecap } from "../../util/nightlyRecap.ts";
import { prospectReport } from "../../util/prospectReport.ts";
import { player } from "../index.ts";
import { enterDraft } from "./draftClass.ts";
import { collegeLevelPlayers, placeCollegePlayer } from "./players.ts";
import { clearScoutWants, scoutWants } from "./scouting.ts";
import { simCollegeGames } from "./sim.ts";
import { collegeLineOf } from "./stats.ts";

// PROSPECTS' TAPES: their own plays from the games they play, the best few of
// each thing their report is about, kept however many games they play.

const NUM_SCHOOLS = 8;
const season = 2016;

const setUp = async () => {
	resetG();
	clearScoutWants();
	const players = [];
	let pid = 0;
	for (let sid = 0; sid < NUM_SCHOOLS; sid++) {
		for (let i = 0; i < 13; i++) {
			const p: any = player.generate(PLAYER.COLLEGE, 19, season + 2, false, 0, {
				firstName: "A",
				lastName: `B${pid}`,
			} as any);
			await player.develop(p, 0);
			p.pid = pid;
			pid += 1;
			p.school = { sid, year0: season };
			placeCollegePlayer(p, season);
			players.push(p);
		}
	}
	await resetCache({ players });
	await putTestSchools(Array.from({ length: NUM_SCHOOLS }, (_, sid) => sid));
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("numActiveTeams", 4);
	g.setWithoutSavingToDB("collegeDraftFrom", season);
	g.setWithoutSavingToDB("collegeGameDetail", "slim" as any);
	g.setWithoutSavingToDB(
		"schoolInfoCache",
		Array.from({ length: NUM_SCHOOLS }, (_, sid) => ({
			abbrev: `S${sid}`,
			region: `School ${sid}`,
			name: "Names",
		})) as any,
	);
};

const night = (day: number): CollegeScheduleGame[] =>
	Array.from({ length: NUM_SCHOOLS / 2 }, (_, k) => ({
		gid: COLLEGE_GID_MIN + day * 100 + k,
		day,
		homeTid: schoolTid(2 * k),
		awayTid: schoolTid(2 * k + 1),
		kind: "conf" as const,
	}));

const rowsWithTape = async () =>
	(await idb.cache.recapReels.getAll()).filter(
		(row) => isCollegeGid(row.gid) && row.scout,
	);

test("a prospect's tape: his own plays, of what his report is about, the best few", async () => {
	await setUp();
	const wants = await scoutWants(1);
	const men = new Map([...wants.values()].flat().map((w) => [w.pid, w]));
	assert.isAbove(men.size, 0);
	for (let day = 1; day <= 5; day++) {
		await simCollegeGames(night(day));
	}

	const rows = await rowsWithTape();
	assert.isAbove(rows.length, 0);
	const count = new Map<string, number>();
	for (const row of rows) {
		const { events, plays } = row.scout!;
		assert.isAbove(plays.length, 0);
		// No night's recap: the prospects' plays alone.
		assert.isTrue(row.year);
		// Its box score kept whole, for the court.
		const game = await idb.cache.games.get(row.gid);
		assert.isAbove(game!.teams[0].players.length, 0);
		for (const play of plays) {
			const want = men.get(play.pid)!;
			assert.include(play.good ? want.strengths : want.weaknesses, play.trait);
			assert.isDefined(READERS[play.trait][play.good ? "good" : "bad"]);
			assert.isAtMost(play.from, play.i);
			assert.isAbove(play.to, play.i);
			// He's in it.
			const e = events[play.i];
			assert.include(
				[e.pid, e.pidAst, e.pidDefense, e.pidTov].concat(
					events[play.i - 1]?.pid,
				),
				play.pid,
			);
			const key = `${play.pid}|${play.trait}|${play.good}`;
			count.set(key, (count.get(key) ?? 0) + 1);
		}
	}
	assert.isAtMost(Math.max(...count.values()), TAPE_PLAYS);

	// Nothing of theirs taken for a night's recap.
	const recap: any = await nightlyRecap({ season, day: 5, college: true });
	assert.strictEqual(recap?.games?.length ?? 0, 0);
});

test("his report: strengths and weaknesses with their ratings, plays and numbers", async () => {
	await setUp();
	// (The pros he's held up against.)
	for (let i = 0; i < 60; i++) {
		const pro: any = player.generate(i % 4, 25, season - 6, true, 0);
		await player.develop(pro, 0);
		pro.pid = 10000 + i;
		await idb.cache.players.put(pro);
	}
	for (let day = 1; day <= 3; day++) {
		await simCollegeGames(night(day));
	}
	const pid = (await rowsWithTape())[0]!.scout!.plays[0]!.pid;
	// (No games but the cache's.)
	idb.league = {
		...mockIDBLeague(),
		getAllFromIndex: async () => [],
	};
	const report = (await prospectReport(pid))!;
	assert.isDefined(report);
	assert.isAbove(report.strengths.length, 0);
	assert.isAbove(report.weaknesses.length, 0);
	for (const trait of [...report.strengths, ...report.weaknesses]) {
		assert.isAbove(trait.ratings.length, 0);
	}
	assert.isAbove(
		[...report.strengths, ...report.weaknesses].flatMap((x) => x.plays).length,
		0,
	);

	// Each level's odds, all of them together 100%, and no worse at his best
	// than as a rookie.
	assert.strictEqual(report.outlook.length, 5);
	for (const when of ["rookie", "best"] as const) {
		assert.approximately(
			report.outlook.reduce((sum, level) => sum + level[when], 0),
			1,
			1e-9,
		);
	}
	assert.isAtMost(report.outlook.at(-1)!.best, report.outlook.at(-1)!.rookie);
	assert.strictEqual(report.comps.length, 3);

	// His season as his stats have it, his games against ranked teams out of it.
	const his = (await idb.cache.players.get(pid))!;
	const line = collegeLineOf(his, season)!;
	const now = report.seasons.at(-1)!;
	assert.strictEqual(now.stats.gp, line.gp);
	assert.approximately(now.stats.pts, line.pts / line.gp, 1e-9);
	assert.isAtMost(report.ranked?.gp ?? 0, line.gp);
	assert.isAtMost(report.ranks!.stats.pts!, report.ranks!.of);

	// The same report every time it's opened.
	assert.deepStrictEqual(await prospectReport(pid), report);

	// Declared, his class in and the draft on (the board is next season's): the
	// same report, held up against his own class, whoever's been picked.
	const before = (await idb.cache.players.get(pid))!;
	const kept = structuredClone(before);
	const others = (await collegeLevelPlayers()).filter((x) => x.pid !== pid);
	const mates = others.slice(0, 30);
	const matesKept = structuredClone(mates);
	for (const x of [before, ...mates]) {
		enterDraft(x);
		await idb.cache.players.put(x);
	}
	g.setWithoutSavingToDB("phase", PHASE.DRAFT);
	const entered = (await prospectReport(pid))!;
	assert.isDefined(entered);
	assert.deepStrictEqual(
		entered.seasons.map((x) => x.stats),
		report.seasons.map((x) => x.stats),
	);
	assert.isAbove(entered.ranks!.of, 1);
	assert.isAbove(entered.strengths.length, 0);
	assert.isAtMost(entered.proj!.pick, 31);
	for (const x of mates.slice(0, 10)) {
		x.tid = 0;
		await idb.cache.players.put(x);
	}
	assert.deepStrictEqual(await prospectReport(pid), entered);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	for (const x of [kept, ...matesKept]) {
		await idb.cache.players.put(x);
	}

	// No visible ratings: none in it.
	g.setWithoutSavingToDB("challengeNoRatings", true);
	const blind = (await prospectReport(pid))!;
	assert.strictEqual(blind.comps.length, 0);
	assert.strictEqual(blind.outlook.length, 0);
	assert.isTrue(blind.seasons.every((x) => x.ovr === undefined));
	for (const trait of [...blind.strengths, ...blind.weaknesses]) {
		assert.strictEqual(trait.ratings.length, 0);
	}

	// A pro has none.
	g.setWithoutSavingToDB("challengeNoRatings", false);
	const p = (await idb.cache.players.get(pid))!;
	p.tid = 0;
	delete p.school;
	await idb.cache.players.put(p);
	assert.isUndefined(await prospectReport(pid));
});
