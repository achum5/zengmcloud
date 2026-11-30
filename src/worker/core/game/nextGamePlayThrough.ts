import { PHASE } from "../../../common/constants.ts";
import {
	type GameAhead,
	injuryAtGame,
} from "../../../common/playThroughInjuriesFactor.ts";
import type { PlayThroughPlan } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import { getPlannedPlayoffGames } from "../../util/plannedPlayoffGames.ts";
import getSchedule from "../season/getSchedule.ts";
import { injuryTicksUntil, ticksBetween } from "./calendarTicks.ts";
import {
	getInjuryClock,
	playThroughDays,
	playThroughRate,
} from "./classicDays.ts";
import {
	getActualPlayThroughInjuries,
	getPlayThroughLimits,
} from "./loadTeams.ts";
import {
	calendarDaysUntil,
	calendarDaysUntilDate,
} from "./refreshCalendarDays.ts";

type PlayThroughTeam = {
	tid: number;
	playThroughInjuries: [number, number];
	playThroughInjuryDays?: [number, number];
	playThroughPlan?: PlayThroughPlan;
};

// How far off a team's next game is (see GameAhead): its game on the
// schedule, or in the playoffs on the NBA calendar, its next one on the
// round's plan when its series is off the night drawn up. Undefined when
// it isn't known.
const nextGameAhead = async (tid: number): Promise<GameAhead | undefined> => {
	const schedule = await getSchedule();
	const injuryClock = await getInjuryClock();
	const own = schedule.find(
		(game) => game.homeTid === tid || game.awayTid === tid,
	);
	if (own) {
		return {
			games: injuryTicksUntil(schedule, injuryClock)(tid, own.gid, own.day),
			days: calendarDaysUntil(schedule, injuryClock?.lastNight)(own.gid),
		};
	}
	if (!injuryClock || g.get("phase") !== PHASE.PLAYOFFS) {
		return;
	}
	const planned = await getPlannedPlayoffGames();
	let date: string | undefined;
	for (const game of planned) {
		if (
			(game.homeTid === tid || game.awayTid === tid) &&
			(date === undefined || game.date < date)
		) {
			date = game.date;
		}
	}
	if (date === undefined) {
		return;
	}
	// The classic days counted by then: through the last night with games
	// before it.
	let nightBefore: string | undefined;
	for (const game of [...schedule, ...planned]) {
		if (
			game.date !== undefined &&
			game.date < date &&
			(nightBefore === undefined || game.date > nightBefore)
		) {
			nightBefore = game.date;
		}
	}
	return {
		games:
			nightBefore === undefined
				? 0
				: ticksBetween(injuryClock.clock, injuryClock.lastNight, nightBefore),
		days: calendarDaysUntilDate(schedule, injuryClock.lastNight)(date),
	};
};

// WHO PLAYS HIS NEXT GAME, of a team's hurt players: back by then, or
// playing through under the team's Play Through Injuries setting (a CPU
// team's, the default, or with the smart CPU its call on each man) - judged
// as that game will judge him (injuryAtGame), by the days he'll have left
// that day. For the roster's injury badges. Nobody while one of the team's
// games is still being played live (the page shows it as it stood at
// tip-off).
export const playsNextGame = async (
	t: PlayThroughTeam,
	players: readonly {
		pid: number;
		injury: { gamesRemaining: number; daysRemaining?: number };
	}[],
): Promise<Set<number>> => {
	const out = new Set<number>();
	const hurt = players.filter((p) => p.injury.gamesRemaining > 0);
	const phase = g.get("phase");
	if (
		hurt.length === 0 ||
		phase < PHASE.REGULAR_SEASON ||
		phase > PHASE.PLAYOFFS
	) {
		return out;
	}
	for (const game of (await getLiveGate()).games.values()) {
		if (game.teams.some((side) => side.tid === t.tid)) {
			return out;
		}
	}
	// (Its next game not known yet - waiting on the round after this one, or
	// on the play-in: by the days he has now, which only go down, so the
	// game will say the same or let him play.)
	const ahead = (await nextGameAhead(t.tid)) ?? { games: 0, days: 0 };
	const playoffs = phase === PHASE.PLAYOFFS;
	const injuryClock = await getInjuryClock();
	const byDays = injuryClock
		? playThroughDays(t, playoffs, playThroughRate(playoffs, injuryClock.clock))
		: undefined;
	const setting = getActualPlayThroughInjuries(t)[playoffs ? 1 : 0];
	const limits = getPlayThroughLimits(t, playoffs);
	for (const p of hurt) {
		if (
			injuryAtGame(p.injury, limits?.get(p.pid) ?? setting, byDays, ahead).plays
		) {
			out.add(p.pid);
		}
	}
	return out;
};
