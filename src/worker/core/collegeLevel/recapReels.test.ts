import { assert, test } from "vitest";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import { placeCollegePlayer } from "./players.ts";
import {
	COLLEGE_GID_MIN,
	isCollegeGid,
	schoolTid,
} from "../../../common/college.ts";
import type { CollegeScheduleGame } from "../../../common/collegeTypes.ts";
import {
	COLLEGE_SAVE_STORIES_RECAP,
	PLAYER,
	SAVE_STORIES_ALL,
} from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { simCollegeGames } from "./sim.ts";
import {
	COLLEGE_REELS_A_NIGHT,
	collegeReelPicks,
	saveCollegeRecapReels,
} from "./recapReels.ts";
import { RECAP_NIGHTS } from "../game/saveRecapReels.ts";
import { nightlyRecap } from "../../util/nightlyRecap.ts";

// A COLLEGE NIGHT'S RECAP VIDEO: your school's game and the Top 25's (the
// national tournament's too), up to 12 a night, the rest of the night
// played as always - no plays kept, no reel.

const NUM_SCHOOLS = 32;
const MINE = 28;
const season = 2016;

const setUp = async () => {
	resetG();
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
	// Schools 0-24 ranked 1-25; the rest not.
	g.setWithoutSavingToDB("schoolPolls", {
		season,
		weeks: [{ day: 0, sids: Array.from({ length: 25 }, (_, i) => i) }],
	} as any);
	g.setWithoutSavingToDB("collegeUserSids", [MINE]);
	// (Only full box scores for the coach's games and the postseason.)
	g.setWithoutSavingToDB("collegeGameDetail", "slim" as any);
};

// Schools 2k and 2k+1 play each other: 0-12 have a ranked school (12 has
// No. 25 against an unranked one), 13 and 15 have none, 14 is mine.
const night = (day: number): CollegeScheduleGame[] =>
	Array.from({ length: NUM_SCHOOLS / 2 }, (_, k) => ({
		gid: COLLEGE_GID_MIN + day * 100 + k,
		day,
		homeTid: schoolTid(2 * k),
		awayTid: schoolTid(2 * k + 1),
		kind: "conf" as const,
	}));

test("a college night's recap video: your school's game and the Top 25's, 12 at most", async () => {
	await setUp();
	const games = night(1);
	const picks = collegeReelPicks(games);
	// Every ranked school's game and mine, the unranked ones not.
	assert.strictEqual(picks.size, 14);
	assert.isTrue(picks.has(games[14]!.gid));
	assert.isFalse(picks.has(games[13]!.gid));
	assert.isFalse(picks.has(games[15]!.gid));

	await simCollegeGames(games, undefined, picks);

	const rows = (await idb.cache.recapReels.getAll()).filter((row) =>
		isCollegeGid(row.gid),
	);
	assert.strictEqual(rows.length, COLLEGE_REELS_A_NIGHT);
	const kept = new Set(rows.map((row) => row.gid));
	// Mine always; the unranked ones never.
	assert.isTrue(kept.has(games[14]!.gid));
	assert.isFalse(kept.has(games[13]!.gid));
	assert.isFalse(kept.has(games[15]!.gid));
	for (const row of rows) {
		assert.strictEqual(row.season, season);
		assert.strictEqual(row.day, 1);
		assert.isAbove(row.reel.plays.length, 0);
		// Two halves (and any overtimes).
		const periods = new Set(row.reel.plays.map((p) => p.period));
		assert.isTrue([...periods].every((period) => period >= 1));
		assert.isTrue(periods.has(1) || periods.has(2));
		// The 3D ratings at tip-off, for the court.
		assert.isDefined(row.ratings);
		// Its box score kept whole for its cards and court, slim box scores
		// or not.
		const game = await idb.cache.games.get(row.gid);
		assert.isAbove(game!.teams[0].players.length, 0);
	}
	// The rest of the night saved as always: slim.
	const unranked = await idb.cache.games.get(games[13]!.gid);
	assert.strictEqual(unranked!.teams[0].players.length, 0);

	// The college night's video, the pros' none of it.
	const recap = await nightlyRecap({ season, day: 1, college: true });
	assert.strictEqual(recap.games.length, COLLEGE_REELS_A_NIGHT);
	const ranked = recap.games.find((game) => game.gid === games[0]!.gid);
	if (ranked) {
		assert.strictEqual(ranked.teams[0].rank, 1);
		assert.strictEqual(ranked.teams[1].rank, 2);
	}
	assert.isFalse(recap.games[0]!.playoffs);
	assert.strictEqual((await nightlyRecap({ season, day: 1 })).games.length, 0);
});

test("a college night's games without a ranked school or yours have no reel", async () => {
	await setUp();
	g.setWithoutSavingToDB("collegeUserSids", []);
	g.setWithoutSavingToDB("schoolPolls", undefined as any);
	const games = night(1);
	assert.strictEqual(collegeReelPicks(games).size, 0);
	await simCollegeGames(games, undefined, collegeReelPicks(games));
	assert.strictEqual((await idb.cache.recapReels.getAll()).length, 0);
});

test("the last few college nights are kept, apart from the pros'", async () => {
	resetG();
	await resetCache();
	const reel = { events: [], plays: [] };
	// A pro night's, on a day a college one has too.
	await idb.cache.recapReels.put({ gid: 5, season, day: 3, reel });
	for (let day = 1; day <= RECAP_NIGHTS + 2; day++) {
		await saveCollegeRecapReels([{ gid: COLLEGE_GID_MIN + day, day, reel }]);
	}
	const rows = await idb.cache.recapReels.getAll();
	assert.isDefined(rows.find((row) => row.gid === 5));
	const days = rows
		.filter((row) => isCollegeGid(row.gid))
		.map((row) => row.day)
		.sort((a, b) => a - b);
	assert.deepEqual(
		days,
		Array.from({ length: RECAP_NIGHTS }, (_, i) => i + 3),
	);
});

test("every college game's story, when Auto-Save Stories asks for them all", async () => {
	await setUp();
	g.setWithoutSavingToDB("collegeSaveStoriesTids", [SAVE_STORIES_ALL]);
	const games = night(1);
	await simCollegeGames(games, undefined, collegeReelPicks(games));

	// The night's recap its 12 as ever; the rest kept at once, on their own.
	const reels = new Set(
		(await idb.cache.recapReels.getAll()).map((row) => row.gid),
	);
	assert.strictEqual(reels.size, COLLEGE_REELS_A_NIGHT);
	const stories = await idb.cache.gameStories.getAll();
	assert.deepEqual(
		stories.map((story) => story.gid).sort((a, b) => a - b),
		games.map((game) => game.gid).filter((gid) => !reels.has(gid)),
	);
	for (const story of stories) {
		assert.isTrue(story.alone);
		assert.isAbove(story.numPlays, 0);
		// Its box score whole: the story plays on it.
		const game = await idb.cache.games.get(story.gid);
		assert.isAbove(game!.teams[0].players.length, 0);
	}
	g.setWithoutSavingToDB("collegeSaveStoriesTids", [
		COLLEGE_SAVE_STORIES_RECAP,
	]);
});
