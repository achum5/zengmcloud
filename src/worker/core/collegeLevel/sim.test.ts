import { placeCollegePlayer } from "./players.ts";
import { schoolTid } from "../../../common/college.ts";
import {
	freshSchoolSeason,
	putSchoolSeason,
	putTestSchools,
	schoolSeasonOf,
} from "../../../test/college/schoolSeasons.ts";
import { schoolStatsNow } from "./read.ts";
import { assert, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { simCollegeGames } from "./sim.ts";
import { collegeLineOf } from "./stats.ts";

// A college game's compact box score reads back to the same game: the
// players' points add up to the team's, and each line matches his season
// stat line.

test("college box scores read back to the game", async () => {
	resetG();
	const season = 2016;
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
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
	await putTestSchools([0, 1, 2, 3]);

	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "reg",
		},
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "conf",
		},
	]);

	for (const gid of [1, 2]) {
		const game = await idb.cache.games.get(gid);
		assert.isDefined(game);
		const [home, away] = game!.teams;
		for (const t of [home!, away!]) {
			const players = t.players!;
			assert.isAtLeast(players.length, 5);
			assert.strictEqual(
				players.reduce((sum: number, p: any) => sum + p.pts, 0),
				t.pts,
			);
			assert.strictEqual(
				players.reduce((sum: number, p: any) => sum + p.fga, 0),
				t.fga,
			);
			for (const p of players) {
				if (p.min > 0) {
					const row = collegeLineOf(
						(await idb.cache.players.get(p.pid))!,
						season,
					);
					assert.strictEqual(row!.pts, p.pts);
					assert.strictEqual(row?.gp, 1);
				}
			}
		}
		assert.strictEqual(game!.won.pts, Math.max(home!.pts, away!.pts));
		assert.isUndefined(await idb.cache.schedule.get(gid));
	}
});

test("each school's head-to-head records: regular season and postseason apart", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	const players = [];
	let pid = 0;
	for (const sid of [0, 1]) {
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
	for (const sid of [0, 1]) {
		await putSchoolSeason(freshSchoolSeason(season, sid, 0, 50));
	}
	await putTestSchools([0, 1]);

	// (A night at a time, as the season plays them.)
	for (const game of [
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "conf" as const,
		},
		{
			gid: 2,
			day: 2,
			homeTid: schoolTid(1),
			awayTid: schoolTid(0),
			kind: "reg" as const,
		},
		{
			gid: 3,
			day: 3,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "ncaa" as const,
		},
	]) {
		await simCollegeGames([game]);
	}

	const ss0 = (await schoolSeasonOf(0, season))!;
	const ss1 = (await schoolSeasonOf(1, season))!;
	// Head-to-head in the pros' headToHeads store, from the lower tid's side.
	const h2h = (await idb.cache.headToHeads.get(season))!;
	const regular = h2h.regularSeason[schoolTid(0)]![schoolTid(1)]!;
	assert.strictEqual(regular.won + regular.lost, 2);
	const post = h2h.playoffs[schoolTid(0)]![schoolTid(1)]!;
	assert.strictEqual(post.won + post.lost, 1);
	assert.strictEqual(post.result, post.won ? "won" : "lost");
	assert.strictEqual(ss0.won + ss0.lost, 3);
	assert.strictEqual(ss1.won + ss1.lost, 3);
	// Its team stats rows, the postseason's apart, as a pro team's.
	const stats0 = await schoolStatsNow(0, season);
	assert.strictEqual(stats0.gp, 3);
	assert.strictEqual(stats0.pts, regular.pts + post.pts);
});

test("a game on a neutral floor: played at its site, its crowd the box score's", async () => {
	resetG();
	const season = 2016;
	g.setWithoutSavingToDB("season", season);
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3]) {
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
	await putTestSchools([0, 1, 2, 3]);
	const site = {
		city: "Pittsburgh",
		state: "PA",
		seats: 19000,
		event: "National Tournament",
		crowd: { att: 17321, fans: [0.3, 0.2] as [number, number], energy: 0.8 },
	};
	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(0),
			awayTid: schoolTid(1),
			kind: "ncaa",
			neutralSite: true,
			site,
		},
		// (One scheduled before games had sites: given one now.)
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "confTourney",
			neutralSite: true,
		},
	]);
	const placed = await idb.cache.games.get(1);
	assert.deepEqual(placed!.site, site);
	assert.strictEqual(placed!.att, 17321);
	const unplaced = await idb.cache.games.get(2);
	assert.isString(unplaced!.site?.city);
	assert.isAbove(unplaced!.att, 0);
	assert.strictEqual(unplaced!.att, unplaced!.site!.crowd!.att);
});
