import {
	clockBlock,
	nextFireForRule,
	prevFireForRule,
	type ClockBlock,
	type ScheduleRule,
} from "./scheduleTime.ts";
import { formatTip } from "./tipTimes.ts";

// THE LEAGUE'S CLOCK, under auto play's "Real clock" (ScheduleRule mode
// "clock"). A league day takes one of the schedule's stretches of real time -
// 20 minutes, say - and its clock runs over it from half an hour before the
// day's first tip to midnight ET. Each game is simmed as the
// clock gets to its tip (tipTimes.ts), and the day ends at midnight
// (game/dayClose.ts).
//
// Pure, all of it: a time on the clock follows from the real time and the
// three numbers the device in charge of simming shares with the room
// (LeagueClock), so every device reads the same one.

// How long before its first tip a day starts, and when one with no games to
// tip does (a night only college plays, the trade deadline).
export const CLOCK_LEAD = 30;
export const CLOCK_OPENS = 17 * 60;
export const CLOCK_CLOSES = 24 * 60;

// The clock of one league day: minutes after midnight ET run from fromEt at
// opensAt (ms) to midnight at closesAt.
export type LeagueClock = ClockBlock & { fromEt: number };

// Where a day's clock starts, from its games' tips.
export const clockFrom = (tips: Iterable<number>) => {
	const first = Math.min(...tips);
	return first === Infinity ? CLOCK_OPENS : first - CLOCK_LEAD;
};

// Real milliseconds in one minute of the clock.
export const msPerClockMinute = ({ opensAt, closesAt, fromEt }: LeagueClock) =>
	(closesAt - opensAt) / (CLOCK_CLOSES - fromEt);

// The clock's time, in minutes after midnight ET.
export const clockTime = (clock: LeagueClock, now: number) =>
	Math.min(
		CLOCK_CLOSES,
		Math.max(
			clock.fromEt,
			clock.fromEt + (now - clock.opensAt) / msPerClockMinute(clock),
		),
	);

// When the clock gets to a time.
export const clockReaches = (clock: LeagueClock, et: number) =>
	clock.opensAt + (et - clock.fromEt) * msPerClockMinute(clock);

// Where the days to come are timed from: now, or the next day's start when the
// one before it ended early.
export const nextDayFrom = (clock: LeagueClock | undefined, now: number) =>
	Math.max(now, clock?.opensAt ?? now);

// How often a clock on screen is looked at: once a second, or, its minutes going
// by in a second or two, often enough that each of them shows for as long as
// the next.
export const clockTickMs = (clock: LeagueClock | undefined, now: number) =>
	clock !== undefined && now >= clock.opensAt
		? Math.min(1000, Math.max(100, msPerClockMinute(clock) / 8))
		: 1000;

// "8:42 PM ET"
export const formatClock = (clock: LeagueClock, now: number) =>
	`${formatTip(Math.floor(clockTime(clock, now)))} ET`;

// The schedule's stretch of real time on now, or else its next one.
export const clockBlockAt = (
	rules: ScheduleRule[],
	now: number,
	afterDeadline: boolean,
): ClockBlock | undefined => {
	let best: { rule: ScheduleRule; at: number } | undefined;
	for (const rule of rules) {
		const at = nextFireForRule(rule, new Date(now), afterDeadline);
		if (at !== undefined && (best === undefined || at < best.at)) {
			best = { rule, at };
		}
	}
	if (best === undefined) {
		return undefined;
	}
	let { opensAt } = clockBlock(best.rule, best.at, afterDeadline);
	// (Rules that overlap: a day starts no sooner than the one before it ends.)
	for (const rule of rules) {
		const ended = prevFireForRule(rule, new Date(best.at - 1), afterDeadline);
		if (ended !== undefined && ended > opensAt) {
			opensAt = ended;
		}
	}
	return { opensAt, closesAt: best.at };
};

// WHAT THE DEVICE IN CHARGE OF SIMMING DOES NEXT.

// The league's day as it stands (the worker's getClockDay).
export type ClockDay = {
	// Which day it is: season, day, and the date of a night only college plays.
	key: string;
	// Some of its games have been played.
	begun: boolean;
	// All of them have, and it's waiting to end.
	due: boolean;
	// In front of a stop the room has to ready up for.
	atStop: boolean;
	fromEt: number;
	// The tips of its games still to be simmed by the clock.
	tips: number[];
};

// The day the clock is on, and its stretch of real time. done: it ended
// before its time was up (somebody simmed the day), and the next one starts
// with the next stretch. fromEt: where its clock started, which stays put
// whatever becomes of its games since (missing on one kept from before this).
export type ClockTurn = ClockBlock & {
	key: string;
	done: boolean;
	fromEt?: number;
};

export type ClockStep =
	// Nothing to do till then (undefined: till something changes).
	| { type: "wait"; until: number | undefined }
	// Sim every game that has tipped by this time on the clock.
	| { type: "tips"; through: number }
	// Sim what's left of the day, and end it.
	| { type: "close" };

// The tolerance the scheduler gives a moment to have arrived.
const ARRIVED_MS = 250;

export const planClock = ({
	now,
	day,
	turn,
	blockAt,
}: {
	now: number;
	day: ClockDay;
	turn: ClockTurn | undefined;
	blockAt: (now: number) => ClockBlock | undefined;
}): {
	turn: ClockTurn | undefined;
	step: ClockStep;
	clock: LeagueClock | undefined;
} => {
	const block = blockAt(now);
	const running = block !== undefined && block.opensAt <= now + ARRIVED_MS;

	if (turn && turn.key !== day.key) {
		// Its day has ended.
		turn = { ...turn, done: true };
	}
	if (turn) {
		if (now < turn.closesAt - ARRIVED_MS) {
			if (block?.closesAt !== turn.closesAt) {
				// The schedule was changed under the day: it goes on by the new one.
				turn = undefined;
			}
		} else if (turn.done) {
			if (now >= turn.closesAt) {
				turn = undefined;
			}
		} else if (
			!day.begun &&
			!day.due &&
			(day.atStop || now - turn.closesAt > turn.closesAt - turn.opensAt)
		) {
			// None of it was played: the room isn't ready for it, or this device
			// was away far past its end. It takes the stretch on now instead.
			turn = undefined;
		} else {
			// Its end - a late one, when this device was away for it.
			return {
				turn,
				step: { type: "close" },
				clock: {
					opensAt: turn.opensAt,
					closesAt: turn.closesAt,
					fromEt: turn.fromEt ?? day.fromEt,
				},
			};
		}
	}

	if (turn === undefined && running && !day.atStop) {
		turn = { ...block, key: day.key, done: false, fromEt: day.fromEt };
	}

	if (turn === undefined || turn.done) {
		if (turn === undefined && day.due && !running) {
			// A day held with no stretch of its own left to end in.
			return { turn, step: { type: "close" }, clock: undefined };
		}
		const next = turn?.done ? blockAt(turn.closesAt) : block;
		return {
			turn,
			step: {
				type: "wait",
				until:
					next === undefined
						? undefined
						: next.opensAt > now
							? next.opensAt
							: next.closesAt,
			},
			clock: next && { ...next, fromEt: day.fromEt },
		};
	}

	const clock: LeagueClock = {
		opensAt: turn.opensAt,
		closesAt: turn.closesAt,
		fromEt: turn.fromEt ?? day.fromEt,
	};
	let through: number | undefined;
	let until = clock.closesAt;
	if (!day.atStop) {
		for (const tip of day.tips) {
			const at = clockReaches(clock, tip);
			if (at <= now + ARRIVED_MS) {
				through = Math.max(through ?? tip, tip);
			} else if (at < until) {
				until = at;
			}
		}
	}
	return {
		turn,
		step:
			through === undefined
				? { type: "wait", until }
				: { type: "tips", through },
		clock,
	};
};
