import { placeCollegePlayer } from "./players.ts";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import { assert, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import { PLAYER } from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { player } from "../index.ts";
import { simCollegeGames } from "./sim.ts";
import { shotClockLength } from "../../../ui/views/LiveGame/court3d/clock.ts";

// A college game watched live: played with every play kept (on the 30 s
// college shot clock), saved as a pro live game is - box score and replay -
// while the rest of its night is played as always.
test("a watched college game comes back with its play-by-play and replay", async () => {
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

	const playByPlay = await simCollegeGames(
		[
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
		],
		1,
	);

	assert.isDefined(playByPlay);
	assert.isAbove(playByPlay!.length, 100);
	assert.strictEqual(shotClockLength(playByPlay as any), 30);

	const replay = await idb.cache.liveGamePlayByPlay.get(1);
	assert.isDefined(replay);
	assert.strictEqual(replay!.playByPlay, playByPlay);
	assert.isNumber(replay!.liveAt);

	// Both games saved as pro games; only the watched one has a replay.
	for (const gid of [1, 2]) {
		const game = await idb.cache.games.get(gid);
		assert.isDefined(game);
		assert.strictEqual(game!.numPeriods, 2);
	}
	assert.isUndefined(await idb.cache.liveGamePlayByPlay.get(2));
});

test("a pro game's shot clock is 24", () => {
	assert.strictEqual(
		shotClockLength([
			{ type: "fga", shotClock: 24 },
			{ type: "fg", shotClock: 3 },
		] as any),
		24,
	);
	assert.strictEqual(shotClockLength([] as any), 24);
});
