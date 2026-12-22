import type { PlayerInjury, Team } from "../../../common/types.ts";
import { playingThroughInjury } from "../../../common/playThroughInjuriesFactor.ts";
import {
	getInjuryClock,
	playThroughDays,
	playThroughRate,
} from "./classicDays.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "./loadTeams.ts";

// WHO SITS WITH AN INJURY AND WHO PLAYS THROUGH IT, for the pages that list
// the hurt: by each team's setting (a user's, in days on the NBA calendar; a
// smart CPU team's own call for each man), as tonight's game will have it.
export const whoPlaysThrough = async (teams: Team[], playoffs: boolean) => {
	const injuryClock = await getInjuryClock();
	const rate = injuryClock
		? playThroughRate(playoffs, injuryClock.clock)
		: undefined;
	const settings = new Map(
		teams
			.filter((t) => !t.disabled)
			.map((t) => [
				t.tid,
				{
					cutoff: getActualPlayThroughInjuries(t)[playoffs ? 1 : 0],
					// On the NBA calendar, the user's setting in days.
					byDays: playThroughDays(t, playoffs, rate),
					// A CPU team's own call for each hurt player (smart CPU).
					limits: getPlayThroughLimits(t, playoffs),
				},
			]),
	);
	return (
		tid: number,
		pid: number,
		injury: Pick<PlayerInjury, "gamesRemaining" | "daysRemaining">,
	) => {
		const setting = settings.get(tid);
		return (
			setting !== undefined &&
			playingThroughInjury(
				injury,
				setting.limits?.get(pid) ?? setting.cutoff,
				setting.byDays,
			).playingThrough
		);
	};
};
