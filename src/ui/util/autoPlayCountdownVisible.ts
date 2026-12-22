import {
	formatClock,
	nightWaitsFor,
	type LeagueClock,
} from "../../common/leagueClock.ts";

// Should the auto-play countdown be on screen at all, and what does it say?
//
// Its own module rather than a helper inside the component, because the
// component imports the scheduler, which imports the worker bridge, which
// cannot be constructed in a test. The same reason autoPlayDeferral.ts is
// separate from the scheduler that uses it.

// How long the clock may sit on 0:00 (the sim it counted down to is running)
// before it is taken for a sim that is not coming - the schedule stopped at the
// end of the regular season under a held snapshot, or the "off" never landed.
export const OVERDUE_GRACE_MS = 60_000;

export const autoPlayCountdownVisible = ({
	enabled,
	nextRunAt,
	waitsFor,
	gated,
	now,
}: {
	enabled: boolean;
	nextRunAt: number | undefined;
	// A playoff night's (SyncedAutoPlay): it goes on past its time for these.
	waitsFor?: number[];
	// The room is being asked to ready up, so the schedule is not what happens
	// next - see the note in AutoPlayCountdown.tsx.
	gated: boolean;
	now: number;
}): boolean =>
	enabled &&
	nextRunAt !== undefined &&
	!gated &&
	(now < nextRunAt + OVERDUE_GRACE_MS ||
		nightWaitsFor({ nextRunAt, waitsFor }, now) !== undefined);

// "12:34", "1:02:03"
export const formatTimer = (ms: number): string => {
	const total = Math.max(0, Math.round(ms / 1000));
	const h = Math.floor(total / 3600);
	const m = Math.floor((total % 3600) / 60);
	const s = total % 60;
	const mm = String(m).padStart(2, "0");
	const ss = String(s).padStart(2, "0");
	return h > 0 ? `${h}:${mm}:${ss}` : `${m}:${ss}`;
};

// "Waiting for BOS", for a playoff night at its end with these teams' users
// still to play their game.
export const waitingForText = (
	tids: number[],
	teamInfoCache: { abbrev: string }[],
) =>
	`Waiting for ${
		tids.length > 2
			? `${tids.length} teams`
			: tids.map((tid) => teamInfoCache[tid]?.abbrev ?? "a team").join(", ")
	}`;

// The time till the next sim - or, on the real clock, the league's own time,
// and between two of its days the time till the next one starts.
export const autoPlayCountdownText = ({
	nextRunAt,
	clock,
	waitsFor,
	teamInfoCache,
	now,
}: {
	nextRunAt: number;
	clock: LeagueClock | undefined;
	waitsFor?: number[];
	teamInfoCache: { abbrev: string }[];
	now: number;
}) => {
	const waiting = nightWaitsFor({ nextRunAt, waitsFor }, now);
	if (waiting) {
		return waitingForText(waiting, teamInfoCache);
	}
	return clock === undefined
		? formatTimer(nextRunAt - now)
		: now < clock.opensAt
			? formatTimer(clock.opensAt - now)
			: formatClock(clock, now);
};
