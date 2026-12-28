import {
	clockBlock,
	collegeAtOnce,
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
// A PLAYOFF NIGHT is one its users play their part of. The other games tip
// and are played live by the clock as on any day, but the night isn't over
// till every user's own game is played and every game still live has got to
// its final - however long past its stretch of time that is - and the next
// one's games come after that (ClockWaits).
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
// opensAt (ms) to midnight - or toEt, for one that goes on past it - at
// closesAt.
export type LeagueClock = ClockBlock & { fromEt: number; toEt?: number };

// Where a day's clock starts, from its games' tips.
export const clockFrom = (tips: Iterable<number>) => {
	const first = Math.min(...tips);
	return first === Infinity ? CLOCK_OPENS : first - CLOCK_LEAD;
};

// Where a playoff night's clock ends: with its last game over (common/
// clockGame.ts), one that goes to overtime too.
const LAST_GAME = 150;
export const playoffClockTo = (tips: Iterable<number>) =>
	Math.max(CLOCK_CLOSES, Math.max(...tips) + LAST_GAME);

// Real milliseconds in one minute of the clock.
export const msPerClockMinute = ({
	opensAt,
	closesAt,
	fromEt,
	toEt = CLOCK_CLOSES,
}: LeagueClock) => (closesAt - opensAt) / (toEt - fromEt);

// The clock's time, in minutes after midnight ET.
export const clockTime = (clock: LeagueClock, now: number) =>
	Math.min(
		clock.toEt ?? CLOCK_CLOSES,
		Math.max(
			clock.fromEt,
			clock.fromEt + (now - clock.opensAt) / msPerClockMinute(clock),
		),
	);

// When the clock gets to a time.
export const clockReaches = (clock: LeagueClock, et: number) =>
	clock.opensAt + (et - clock.fromEt) * msPerClockMinute(clock);

// The teams a playoff night is waiting for, its time up (SyncedAutoPlay's
// waitsFor and nextRunAt). Undefined: it isn't.
export const nightWaitsFor = (
	{
		nextRunAt,
		waitsFor,
	}: { nextRunAt?: number | undefined; waitsFor?: number[] | undefined },
	now: number,
) =>
	waitsFor !== undefined &&
	waitsFor.length > 0 &&
	nextRunAt !== undefined &&
	now >= nextRunAt
		? waitsFor
		: undefined;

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

// What a playoff night waits for before it ends.
export type ClockWaits = {
	// The teams whose users still have their own game tonight to play, or are
	// playing it out.
	tids: number[];
	// A game is still being played live, and till when, if that's known (one
	// its user is playing out takes as long as they take). Before the night
	// has started, one of the day before's.
	live: boolean;
	liveTill?: number;
};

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
	// A date only college plays on.
	collegeOnly?: boolean;
	fromEt: number;
	toEt?: number;
	// The tips of its games still to be simmed by the clock.
	tips: number[];
	// A playoff night.
	waits?: ClockWaits;
};

// Whether the schedule has the day simmed as soon as it comes, with no time of
// its own.
export const goesAtOnce = (day: ClockDay, rules: readonly ScheduleRule[]) =>
	day.collegeOnly === true && !day.atStop && collegeAtOnce(rules);

// The day the clock is on, and its stretch of real time. done: it ended
// before its time was up (somebody simmed the day), and the next one starts
// with the next stretch. fromEt: where its clock started, which stays put
// whatever becomes of its games since (missing on one kept from before this),
// and so does toEt. waiting: its time is up, and it has gone on to wait for
// its users' own games.
export type ClockTurn = ClockBlock & {
	key: string;
	done: boolean;
	fromEt?: number;
	toEt?: number;
	waiting?: boolean;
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

type ClockPlan = {
	turn: ClockTurn | undefined;
	step: ClockStep;
	clock: LeagueClock | undefined;
};

const turnClock = (turn: ClockTurn, day: ClockDay): LeagueClock => {
	const toEt = turn.toEt ?? day.toEt;
	return {
		opensAt: turn.opensAt,
		closesAt: turn.closesAt,
		fromEt: turn.fromEt ?? day.fromEt,
		...(toEt === undefined ? {} : { toEt }),
	};
};

const newTurn = (block: ClockBlock, day: ClockDay): ClockTurn => ({
	...block,
	key: day.key,
	done: false,
	fromEt: day.fromEt,
	...(day.toEt === undefined ? {} : { toEt: day.toEt }),
});

// A PLAYOFF NIGHT TAKES THE STRETCH ON NOW, its games still to tip one after
// another. The night before may have waited for a user far into it, or the
// season's last games may still be on: with most of the stretch left the clock
// goes over what is left of it, and with less the night comes with the next
// one. Undefined: it can't be said yet when it starts.
const nightTurn = (
	now: number,
	day: ClockDay,
	waits: ClockWaits,
	block: ClockBlock,
): ClockTurn | undefined => {
	const from = waits.live && !day.begun ? waits.liveTill : now;
	if (from === undefined) {
		return undefined;
	}
	const turn = newTurn(block, day);
	if (
		day.tips.length === 0 ||
		clockReaches(turnClock(turn, day), Math.min(...day.tips)) > from
	) {
		return turn;
	}
	if ((block.closesAt - from) * 2 < block.closesAt - block.opensAt) {
		return { ...turn, done: true };
	}
	return {
		...turn,
		opensAt: from,
		// (Part of it played already: on from the next tip.)
		fromEt: day.begun ? Math.max(day.fromEt, clockFrom(day.tips)) : day.fromEt,
	};
};

// What's left of a day whose time is up.
const planEnd = (now: number, day: ClockDay, turn: ClockTurn): ClockPlan => {
	const clock = turnClock(turn, day);
	const { waits } = day;
	if (waits && waits.tids.length > 0) {
		return {
			turn: { ...turn, waiting: true },
			step: { type: "wait", until: undefined },
			clock,
		};
	}
	if (waits?.live) {
		return {
			turn,
			step: {
				type: "wait",
				until:
					waits.liveTill !== undefined && waits.liveTill > now
						? waits.liveTill
						: undefined,
			},
			clock,
		};
	}
	return { turn, step: { type: "close" }, clock };
};

export const planClock = ({
	now,
	day,
	turn,
	atOnce = false,
	blockAt,
}: {
	now: number;
	day: ClockDay;
	turn: ClockTurn | undefined;
	// See goesAtOnce.
	atOnce?: boolean;
	blockAt: (now: number) => ClockBlock | undefined;
}): ClockPlan => {
	const block = blockAt(now);
	const running = block !== undefined && block.opensAt <= now + ARRIVED_MS;
	const { waits } = day;

	if (turn && turn.key !== day.key) {
		// Its day has ended.
		turn = { ...turn, done: true };
	}
	if (atOnce && block !== undefined) {
		// (The stretch on now is the next day's - unless the day before this one
		// ended in the middle of it.)
		return {
			turn: turn?.done ? turn : undefined,
			step: { type: "close" },
			clock: turnClock(newTurn(block, day), day),
		};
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
			(day.atStop ||
				(!waits && now - turn.closesAt > turn.closesAt - turn.opensAt))
		) {
			// None of it was played: the room isn't ready for it, or this device
			// was away far past its end. It takes the stretch on now instead.
			turn = undefined;
		} else if (waits && day.tips.length > 0) {
			// This device was away for some of a playoff night: the games it has
			// left take the stretch on now, rather than all being played at once.
			turn = undefined;
		} else {
			// Its end - a late one, when this device was away for it.
			return planEnd(now, day, turn);
		}
	}

	if (turn === undefined && !day.atStop) {
		if (waits && day.begun && day.tips.length === 0) {
			// Taken over from another device with nothing left to tip: the night
			// is at its end.
			const closesAt = Math.min(now, block?.opensAt ?? now);
			return planEnd(
				now,
				day,
				newTurn(
					{
						opensAt:
							closesAt - (block ? block.closesAt - block.opensAt : 60_000),
						closesAt,
					},
					day,
				),
			);
		}
		if (running && waits) {
			turn = nightTurn(now, day, waits, block);
			if (turn === undefined) {
				return {
					turn,
					step: { type: "wait", until: undefined },
					clock: undefined,
				};
			}
		} else if (running) {
			turn = newTurn(block, day);
		}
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
			clock: next && turnClock(newTurn(next, day), day),
		};
	}

	const clock = turnClock(turn, day);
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
