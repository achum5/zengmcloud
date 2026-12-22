import { PHASE } from "../../../common/constants.ts";
import type { GameResults } from "../../../common/types.ts";
import { expectClockGames } from "../../util/clockGames.ts";
import { encodeTimeline } from "../../util/gameTimeline.ts";
import { g } from "../../util/index.ts";

// GAMES SIMMED BY THE LEAGUE'S CLOCK, THEIR RESULTS ABOUT TO BE WRITTEN: they
// are live from here (util/clockGames.ts) - before a man's line, an injury or
// a clinch of theirs is in the file, and before any of it can pop up. As
// beforeLiveResult.ts is for a game being watched, but nothing opens or
// freezes here: a clock's games are live on every device alike.
export const beforeClockResults = (results: GameResults[]) => {
	const clocked = results.filter((result) => result.onClock !== undefined);
	if (clocked.length === 0) {
		return;
	}
	const numPeriods = g.get("numPeriods");
	const playoffs = g.get("phase") === PHASE.PLAYOFFS;
	expectClockGames(
		clocked.map((result) => ({
			gid: result.gid,
			day: result.day,
			onClock: result.onClock,
			numPeriods,
			playoffs,
			teams: [{ tid: result.team[0].id }, { tid: result.team[1].id }],
			...(result.timeline ? encodeTimeline(result.timeline) : {}),
		})),
	);
};
