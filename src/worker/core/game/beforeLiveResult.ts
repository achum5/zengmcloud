import type { GameResults } from "../../../common/types.ts";
import { markLiveEvents } from "../../util/liveGameGate.ts";
import { local, toUI } from "../../util/index.ts";
import { setLiveSimRatingsStatsPopoverPlayers } from "./setLiveSimRatingsStatsPopoverPlayers.ts";

// A GAME BEING WATCHED LIVE, ITS RESULT ABOUT TO BE WRITTEN: what this device
// does first. The same for a pro game (play.ts cbSaveResults) and a school's
// (collegeLevel/sim.ts simCollegeGames), so a game is watched the same way
// whichever league it's in.
export const beforeLiveResult = async (
	gid: number,
	// The watched game's result (the others played with it, if any: their
	// men's lines are kept too).
	results: Pick<GameResults, "team">[],
	// Its replay row, stamped live, where the caller writes it here.
	saveLiveReplay?: () => Promise<void>,
) => {
	// Remember WHICH game the playback is for, so only that game's page can
	// declare it over. onLiveSimOver used to clear unconditionally, and any
	// other live game page - a finished game in a second tab, a replay hitting
	// its final play - would clear the flag mid-playback and un-hide
	// everything it exists to hide (phase text, ready-up, the score ticker).
	local.liveSimGid = gid;
	// (The newest story here before the result: what comes after it, the
	// season's end among it, waits for the final - see liveEventMark.)
	await markLiveEvents(gid);
	// Before the result is written, so LeagueTopBar can not update with it.
	await toUI("updateLocal", [{ liveGameInProgress: true, ownLiveSim: true }]);

	// The replay row, stamped live, goes in BEFORE the result: it is how every
	// other device in the room knows this result is to be watched, not read
	// (see noticeLiveResults). Its broadcast reaches them only once the whole
	// play-by-play has uploaded, the result's own sync usually well before
	// that - and should anything drain the tracker partway through this, the
	// marker is already out ahead of the score.
	if (saveLiveReplay) {
		try {
			await saveLiveReplay();
		} catch (error) {
			console.error("Failed to save game play-by-play", error);
		}
	}

	// Each man as he stood going in, for the ratings/stats popover while the
	// game plays out. Before his line is written.
	await setLiveSimRatingsStatsPopoverPlayers(results as GameResults[]);
};
