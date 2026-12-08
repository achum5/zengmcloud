import { placeCollegePlayer } from "./players.ts";
import { putTestSchools } from "../../../test/college/schoolSeasons.ts";
import { assert, test } from "vitest";
import { schoolTid } from "../../../common/college.ts";
import {
	COLLEGE_SAVE_REPLAYS_DRAMATIC,
	COLLEGE_SAVE_REPLAYS_NATIONAL,
	PLAYER,
} from "../../../common/constants.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { simCollegeGames } from "./sim.ts";
import { collegeReplayKept, collegeReplayPlays } from "./replays.ts";

const setUp = async () => {
	resetG();
	const season = 2016;
	const players = [];
	let pid = 0;
	for (const sid of [0, 1, 2, 3, 4, 5]) {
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
	await putTestSchools([0, 1, 2, 3, 4, 5]);
};

// Auto-Save Replays' college box: a picked school's game and a picked
// kind's game are saved as replays (not stamped live), the rest aren't.
test("college games auto-save replays for picked schools and kinds", async () => {
	await setUp();
	g.setWithoutSavingToDB("collegeSaveReplaysTids", [
		schoolTid(0),
		COLLEGE_SAVE_REPLAYS_NATIONAL,
	]);
	await simCollegeGames([
		{
			gid: 1,
			day: 1,
			homeTid: schoolTid(1),
			awayTid: schoolTid(0),
			kind: "reg",
		},
		{
			gid: 2,
			day: 1,
			homeTid: schoolTid(2),
			awayTid: schoolTid(3),
			kind: "ncaa",
		},
		{
			gid: 3,
			day: 1,
			homeTid: schoolTid(4),
			awayTid: schoolTid(5),
			kind: "confTourney",
		},
	]);

	for (const gid of [1, 2]) {
		const replay = await idb.cache.liveGamePlayByPlay.get(gid);
		assert.isDefined(replay, `game ${gid}`);
		assert.isAbove(replay!.playByPlay.length, 100);
		assert.isUndefined(replay!.liveAt);
		assert.isDefined(await idb.cache.games.get(gid));
	}
	assert.isUndefined(await idb.cache.liveGamePlayByPlay.get(3));
	assert.isDefined(await idb.cache.games.get(3));
});

test("feats & game winners: every game played with its plays, kept only if it earned it", () => {
	const rules = new Set([COLLEGE_SAVE_REPLAYS_DRAMATIC]);
	const game = {
		kind: "reg" as const,
		homeTid: schoolTid(0),
		awayTid: schoolTid(1),
	};
	assert.isTrue(collegeReplayPlays(rules, game));
	assert.isFalse(collegeReplayKept(rules, game, { feats: 0, clutchPlays: 0 }));
	assert.isTrue(collegeReplayKept(rules, game, { feats: 1, clutchPlays: 0 }));
	assert.isTrue(collegeReplayKept(rules, game, { feats: 0, clutchPlays: 1 }));
	assert.isFalse(collegeReplayPlays(new Set(), game));
});
