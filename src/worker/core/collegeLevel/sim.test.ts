import { assert, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { decodeBoxTeam, decodeStatsRow } from "../../../common/collegeBox.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
import { g } from "../../util/index.ts";
import { newSchoolSeason, schoolSeasonRid } from "./season.ts";
import { collegeStatsRid, simCollegeGames } from "./sim.ts";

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
			players.push(p);
		}
	}
	await resetCache({ players });

	await simCollegeGames([
		{ gid: 1, day: 1, homeSid: 0, awaySid: 1, kind: "reg" },
		{ gid: 2, day: 1, homeSid: 2, awaySid: 3, kind: "conf" },
	]);

	for (const gid of [1, 2]) {
		const game = await idb.cache.collegeGames.get(gid);
		assert.isDefined(game);
		const [home, away] = game!.teams.map(decodeBoxTeam);
		for (const t of [home!, away!]) {
			const players = t.players!;
			assert.isAtLeast(players.length, 5);
			assert.strictEqual(
				players.reduce((sum, p) => sum + p.pts, 0),
				t.pts,
			);
			assert.strictEqual(
				players.reduce((sum, p) => sum + p.fga, 0),
				t.fga,
			);
			for (const p of players) {
				if (p.min > 0) {
					const row = await idb.cache.collegeStats.get(
						collegeStatsRid(season, p.pid),
					);
					assert.strictEqual(decodeStatsRow(row!).pts, p.pts);
					assert.strictEqual(row?.gp, 1);
				}
			}
		}
		assert.strictEqual(game!.won.pts, Math.max(home!.pts, away!.pts));
		assert.isUndefined(await idb.cache.collegeSchedule.get(gid));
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
			players.push(p);
		}
	}
	await resetCache({ players });
	for (const sid of [0, 1]) {
		await idb.cache.schoolSeasons.put(newSchoolSeason(season, sid, 0, 50));
	}

	// (A night at a time, as the season plays them.)
	for (const game of [
		{ gid: 1, day: 1, homeSid: 0, awaySid: 1, kind: "conf" as const },
		{ gid: 2, day: 2, homeSid: 1, awaySid: 0, kind: "reg" as const },
		{ gid: 3, day: 3, homeSid: 0, awaySid: 1, kind: "ncaa" as const },
	]) {
		await simCollegeGames([game]);
	}

	const ss0 = (await idb.cache.schoolSeasons.get(schoolSeasonRid(season, 0)))!;
	const ss1 = (await idb.cache.schoolSeasons.get(schoolSeasonRid(season, 1)))!;
	const [won, lost, pts, oppPts] = ss0.h2h![1]!;
	assert.strictEqual(won! + lost!, 2);
	assert.deepStrictEqual(ss1.h2h![0], [lost, won, oppPts, pts]);
	assert.strictEqual(ss0.h2hPost![1]![0]! + ss0.h2hPost![1]![1]!, 1);
	assert.strictEqual(ss0.won + ss0.lost, 3);
	assert.strictEqual(ss0.pts, pts! + ss0.h2hPost![1]![2]!);
});
