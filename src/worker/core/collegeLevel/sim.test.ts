import { assert, test } from "vitest";
import { PLAYER } from "../../../common/constants.ts";
import { decodeBoxTeam, decodeStatsRow } from "../../../common/collegeBox.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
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
