// The one exception to sim authority: your OWN team's single game.
//
// Everything else that advances the shared timeline is refused on a device that
// is not in charge of simming (see isSimAuthorityLockedCall and the guard in
// worker/index.ts). A single game is safe to carve out because it is a disjoint
// slice of the schedule day, and simDayClaimPolicy.ts already fences slices
// atomically - two devices can never both sim the same gid, whatever the UI
// allows. The policy in common/ownGameSim.ts decides; this module gathers the
// facts it needs.
//
// "Sim game" and "Watch game" are the same call with one extra flag - the
// play-by-play logger is passive and never touches the RNG - so both are
// treated identically here. Any two independent sims of a gid produce DIFFERENT
// games, so the hazard was never live-sim-specific.

import {
	autoSimsOwnGamesAt,
	decideOwnGameSim,
	DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS,
	type OwnGameSimDecision,
} from "../../../common/ownGameSim.ts";
import { isCollegeGid, schoolTid } from "../../../common/college.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { idb } from "../../db/index.ts";
import { shownSchoolSid } from "../collegeLevel/shownSchool.ts";
import { g, local } from "../../util/index.ts";
import { getGlobalSettings } from "../../util/getGlobalSettings.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { maySim, simmedByServer } from "./leagueServer.ts";
import { onlyWatches } from "./partHere.ts";
import { getRoomAutoPlay } from "./roomAutoPlayClock.ts";

const OWN_GAME_ACTIONS = new Set(["simGame", "liveGame"]);

// Is this the kind of call the exception could ever apply to? Cheap and
// synchronous, so the expensive lookup below only runs for the two actions.
export const isOwnGameSimCall = (type: string, name: string): boolean =>
	type === "actions" && OWN_GAME_ACTIONS.has(name);

// Does this gid belong to the team the device currently controls?
//
// g.userTid, NOT userTids: in multi-team mode the exception follows the team
// that is actually selected, so controlling several teams does not turn into
// permission to sim several games out from under the simmer.
//
// A college game: the school this device coaches, or coaching none, follows
// (shownSchoolSid - per device, as userTid), as a pro spectator's team is
// his to watch (Alex 12-08).
const gidIsOwnGame = async (gid: number): Promise<boolean> => {
	if (isCollegeGid(gid)) {
		const sid = shownSchoolSid();
		if (sid === undefined) {
			return false;
		}
		const tid = schoolTid(sid);
		const game = (await idb.cache.collegeSchedule()).find(
			(row) => row.gid === gid,
		);
		return !!game && (game.homeTid === tid || game.awayTid === tid);
	}
	const userTid = g.get("userTid");
	const schedule = await idb.cache.schedule.getAll();
	const game = schedule.find((row) => row.gid === gid);
	if (game) {
		return game.homeTid === userTid || game.awayTid === userTid;
	}
	// Not on the schedule any more - already played, or a stale click. Either
	// way there is nothing here to grant.
	return false;
};

export const decideOwnGameSimCall = async (
	param: unknown,
): Promise<OwnGameSimDecision> => {
	const gid = typeof param === "number" ? param : undefined;
	if (gid === undefined) {
		return { allow: false, reason: "You can only sim your own team's game." };
	}

	const engine = getSyncEngine();
	const settings = await getGlobalSettings();
	// (A server plays what it is asked for before what comes after it.)
	const nextRunAt = simmedByServer()
		? undefined
		: autoSimsOwnGamesAt(getRoomAutoPlay());

	return decideOwnGameSim({
		// (Whoever may have the league's server sim may have any game played, as
		// whoever is in charge of simming may. Somebody who only watches has none
		// of their own.)
		isOwnGame: maySim() || (!onlyWatches() && (await gidIsOwnGame(gid))),
		isAuthority: engine?.isAuthority() ?? false,
		connectedAndReady: engine !== undefined,
		// Only a live sim already playing ON THIS DEVICE. A league-mate's
		// broadcast is no obstacle: their gid and yours are disjoint slices to
		// the day-claim fence, the broadcast slot is first-come-first-served
		// (startLiveBroadcast keeps a second sim local rather than clobbering
		// the room's watch party), and watching is left by navigating away -
		// which pressing Sim does. This used to be room-wide, which meant one
		// person's slow playback locked everyone else out of watching their own
		// game until it ended.
		simInFlight: local.liveSimGid !== undefined,
		msUntilAutoSim: nextRunAt === undefined ? undefined : nextRunAt - roomNow(),
		cutoffSeconds:
			settings.ownGameSimCutoffSeconds ?? DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS,
	});
};
