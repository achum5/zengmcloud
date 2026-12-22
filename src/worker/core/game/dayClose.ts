// THE END OF A DAY AS A STEP OF ITS OWN.
//
// A day's end (play.ts countDownDay: injuries heal, trade waits run down,
// front offices deal and sign, the college night) has always run in the same
// breath as the day's last game. A sim can now hold it (play's holdDayClose):
// the last game is saved, and the day's identity is kept in the replicated
// game attribute `dayCloseDue` instead. The close then runs as a step of its
// own - game.closeDay, or the first thing the next full day's sim does -
// and nothing of the next day (its games, a phase change) can come before
// it. Without a hold, nothing changes: the close still runs right after the
// last game.
//
// The close is an advance: it runs where the league's advances run
// (advancesHere), published as one, and in a shared league it is claimed on
// the room's sim-day fence as a slice of its own day (DAY_CLOSE_GID), so two
// devices can't both close it - with dailyCountdownGate.ts's stamp behind
// that, as before.

import type { LeagueClock } from "../../../common/leagueClock.ts";
import type { GameAttributesLeague } from "../../../common/types.ts";

export type DayCloseDue = NonNullable<GameAttributesLeague["dayCloseDue"]>;

// The close's place on the sim-day fence: a slice of its day no game's gid
// can be (game gids are never negative).
export const DAY_CLOSE_GID = -1;

// Whether a held close is still this season's to run. One from a season gone
// (a league reset or imported past it) is dropped, never run on the new one.
export const dueThisSeason = (
	due: DayCloseDue | undefined,
	season: number,
): due is DayCloseDue => due !== undefined && due.season === season;

// WHO HAS ALREADY PLAYED TODAY: every player in a saved game of this season
// and schedule day (day numbers don't restart within a season, the playoffs'
// included). A day played in slices - a game watched first, games simmed at
// their tips - leaves time between games for trades, and a man who played for
// one team tonight doesn't suit up for another.
export const pidsPlayedOn = (
	games: {
		season: number;
		day?: number;
		teams: { players: { pid: number; gp?: number; min?: number }[] }[];
	}[],
	season: number,
	day: number | undefined,
) => {
	const pids = new Set<number>();
	if (day === undefined) {
		return pids;
	}
	for (const game of games) {
		if (game.season !== season || game.day !== day) {
			continue;
		}
		for (const t of game.teams) {
			for (const p of t.players) {
				if ((p.gp ?? 0) > 0 || (p.min ?? 0) > 0) {
					pids.add(p.pid);
				}
			}
		}
	}
	return pids;
};

// A team's men for tonight with those who already played today left out -
// but never fewer than a lineup: a team traded down that far keeps the
// fewest of them it needs, in its own order.
export const withoutPlayedToday = <T extends { pid: number }>(
	players: T[],
	playedToday: Set<number>,
	lineup: number,
): T[] => {
	if (playedToday.size === 0) {
		return players;
	}
	const fresh = players.filter((p) => !playedToday.has(p.pid));
	if (fresh.length >= lineup) {
		return fresh;
	}
	const need = new Set(
		players
			.filter((p) => playedToday.has(p.pid))
			.slice(0, Math.min(lineup, players.length) - fresh.length)
			.map((p) => p.pid),
	);
	return players.filter((p) => !playedToday.has(p.pid) || need.has(p.pid));
};

// What a sim does with its day's end (play.ts): holdDayClose keeps it for a
// step of its own; closeOnly is that step, a held day's end run alone. gids:
// only these of the day's games, as one slice of it - the ones that have
// tipped, by the clock (clockDay.ts), kept on each game, and so is speed3d, how
// fast its 3D plays.
export type DayStep = {
	holdDayClose?: boolean;
	closeOnly?: boolean;
	gids?: number[];
	clock?: LeagueClock;
	speed3d?: number;
};
