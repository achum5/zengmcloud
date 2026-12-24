// ONE GAME PLAYED BY THE LEAGUE'S SERVER for this device, as all of them are: a
// GM's own, or any for a commissioner. To be watched, it comes back whole with
// the rest of what it changed, and from there is as one simmed here is
// (game/play.ts): played out on this screen, and for whoever joins.

import { isCollegeGid } from "../../../common/college.ts";
import type { Conditions } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { helpers, local, toUI } from "../../util/index.ts";
import { shownSchoolSid } from "../collegeLevel/shownSchool.ts";
import { beforeLiveResult } from "../game/beforeLiveResult.ts";
import { clockGamePayload, startLiveBroadcast } from "./connect.ts";
import {
	askServerToCall,
	askServerToMove,
	isCommissioner,
} from "./leagueServer.ts";

const ask = (gid: number, watch: boolean, conditions: Conditions) =>
	isCommissioner()
		? askServerToCall(
				"actions",
				watch ? "liveGame" : "simGame",
				gid,
				conditions,
			)
		: askServerToMove(
				"simMyGame",
				{ gid, sid: shownSchoolSid(), watch },
				conditions,
			);

// Everybody who may play in it, as a result has them.
const lineups = async (gid: number) => {
	const game = [
		...(await idb.cache.schedule.getAll()),
		...(await idb.cache.collegeSchedule()),
	].find((game) => game.gid === gid);
	const team = await Promise.all(
		(game ? [game.homeTid, game.awayTid] : []).map(async (tid) => ({
			player: (await idb.cache.players.indexGetAll("playersByTid", tid)).map(
				({ pid }) => ({ id: pid }),
			),
		})),
	);
	return [{ team }] as unknown as Parameters<typeof beforeLiveResult>[1];
};

// `why`: it wasn't played.
export const playGameOnServer = async (
	gid: number,
	watch: boolean,
	conditions: Conditions,
): Promise<{ why?: string }> => {
	if (!watch) {
		return ask(gid, false, conditions);
	}
	const page = helpers.leagueUrl(["live_game"]);
	await toUI("realtimeUpdate", [[], page, { fromAction: true }], conditions);
	// (From before its result can get here.)
	await beforeLiveResult(gid, await lineups(gid));

	const { why } = await ask(gid, true, conditions);
	if (local.liveSimGid !== gid) {
		// (Walked out on meanwhile. It counts all the same.)
		return { why };
	}
	const payload = why === undefined ? await clockGamePayload(gid) : undefined;
	if (!payload) {
		local.liveSimGid = undefined;
		await toUI("updateLocal", [
			{ liveGameInProgress: false, ownLiveSim: false },
		]);
		await toUI(
			"realtimeUpdate",
			[
				[],
				helpers.leagueUrl(
					isCollegeGid(gid)
						? ["daily_schedule", "college"]
						: ["daily_schedule"],
				),
			],
			conditions,
		);
		return {
			why: why ?? "That game was played, but it couldn't be loaded to watch.",
		};
	}
	const { playByPlay } = payload;
	void startLiveBroadcast(gid, playByPlay);
	await toUI(
		"realtimeUpdate",
		[["gameSim"], page, { gidOneGame: gid, playByPlay }],
		conditions,
	);
	return {};
};
