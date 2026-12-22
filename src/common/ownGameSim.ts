import type { SyncedAutoPlay } from "./types.ts";

// May this device sim its OWN team's game while someone else is in charge of
// simming?
//
// Normally every timeline advance requires sim authority, because two devices
// simming the same games double-apply every incremental aggregate (team
// records, head-to-heads, player stats) and diverge from the game log
// permanently. Your own single game is the one safe exception, because a sim of
// one gid is a disjoint slice: the server-side fence in simDayClaimPolicy.ts
// already tracks which gids of a day have been claimed and refuses an
// overlapping ask, and that is what actually makes this safe.
//
// This function is the POLICY, not the safety. The fence is the safety. What
// this adds is avoiding the collision in the first place, because the fence's
// refusal is blunt: an auto-play device asking for a whole day that includes a
// gid you already simmed has its ENTIRE claim refused, so the room loses that
// tick. Hence the cutoff below.
//
// Lives in `common` because the worker enforces it and the UI greys the buttons
// with it, and the build blocks UI code from importing worker modules.

// Seconds before the scheduled auto sim during which a non-simming device may
// not start one of its own.
//
// The window only has to cover UPLOAD LATENCY, not the length of a live sim:
// the game is simulated and published immediately, and the live sim is just the
// animation playing afterwards. So the race is "I pressed sim and the record
// has not reached the simmer yet", which is seconds.
export const DEFAULT_OWN_GAME_SIM_CUTOFF_SECONDS = 45;

// When a scheduled sim would next play a user's own game for them, for the
// cutoff: never on a playoff night of the real clock, which waits for it.
export const autoSimsOwnGamesAt = (
	autoPlay: Pick<SyncedAutoPlay, "nextRunAt" | "waitsFor"> | undefined,
) => (autoPlay?.waitsFor === undefined ? autoPlay?.nextRunAt : undefined);

export type OwnGameSimDecision =
	| { allow: true }
	| { allow: false; reason: string };

export const decideOwnGameSim = ({
	isOwnGame,
	isAuthority,
	connectedAndReady,
	simInFlight,
	msUntilAutoSim,
	cutoffSeconds,
}: {
	// Does the game involve the team this device currently controls? In
	// multi-team mode that is the SELECTED team, not every team owned.
	isOwnGame: boolean;
	// The device in charge of simming plays by the ordinary rules; this
	// exception is not for it.
	isAuthority: boolean;
	connectedAndReady: boolean;
	// A live sim already playing ON THIS DEVICE. A league-mate's broadcast
	// running elsewhere in the room does NOT block: their game and yours are
	// different gids, so the day-claim fence grants them as disjoint slices, and
	// the broadcast slot is first-come-first-served (a second sim plays locally
	// rather than clobbering the room's watch party - see startLiveBroadcast).
	// Blocking the whole room on one person's playback meant nobody else could
	// watch their own game until it ended, which is the opposite of what
	// everyone-can-watch was for.
	simInFlight: boolean;
	// Until the room's scheduled auto sim. Undefined when nobody is auto-playing,
	// which removes the race entirely.
	msUntilAutoSim: number | undefined;
	cutoffSeconds: number;
}): OwnGameSimDecision => {
	if (isAuthority) {
		return { allow: true };
	}
	if (!connectedAndReady) {
		return { allow: false, reason: "Not connected to the league yet." };
	}
	if (!isOwnGame) {
		return {
			allow: false,
			reason: "You can only sim your own team's game.",
		};
	}
	if (simInFlight) {
		return {
			allow: false,
			reason: "A live sim is already playing on this device.",
		};
	}
	if (
		msUntilAutoSim !== undefined &&
		Number.isFinite(msUntilAutoSim) &&
		msUntilAutoSim <= cutoffSeconds * 1000
	) {
		return {
			allow: false,
			reason: `Too close to the scheduled sim — wait for it to play this day.`,
		};
	}
	return { allow: true };
};
