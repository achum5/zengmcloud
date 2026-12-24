// THE CLOCKS OF DRAFT NIGHT, with auto play on: when the lottery and the draft
// start, and how long each pick has, by the league's settings for it
// (common/draftTimes.ts).

import {
	draftClockOpens,
	draftClockOut,
	draftClockRan,
	nextTimeOfDay,
	parseDraftHours,
	parseDraftTime,
	pickTimeOf,
} from "../src/common/draftTimes.ts";
import { isWaitedFor } from "../src/worker/core/sync/absentGms.ts";
import { draftStartsBy } from "../src/worker/core/sync/draftNight.ts";
import type { StepInFront } from "../src/worker/core/sync/draftReady.ts";
import { g } from "../src/worker/util/index.ts";
import type { StepClock } from "./steps.ts";

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;

// Nobody is to miss the lottery, or the draft, for having slept on what came
// before it.
const AHEAD_MS = 12 * HOUR_MS;

type Timed = {
	clock: StepClock;
	// Undefined: it waits for somebody, however long.
	at?: number;
	// The clock stands still till then.
	opens?: number;
};

// What it goes by now. With that changed, it counts from now on: nobody runs
// out of time by a shorter limit, and nothing starts at once.
const goingBy = (
	clock: StepClock,
	goesBy: string,
	now: number,
	first: number,
): StepClock =>
	clock.goesBy === goesBy
		? clock
		: {
				...clock,
				goesBy,
				from: clock.goesBy === undefined ? first : Math.max(first, now),
				used: undefined,
			};

const startsAt = (
	before: StepClock,
	now: number,
	timeZone: string,
): Timed | undefined => {
	const how = draftStartsBy();
	const time = parseDraftTime(g.get("draftStartTime"), timeZone);
	if (how === "manual") {
		return { clock: before };
	}
	if (how === "ready" || !time) {
		return undefined;
	}
	const clock = goingBy(
		before,
		`${time.minutes} ${time.timeZone}`,
		now,
		before.since + AHEAD_MS,
	);
	let at = nextTimeOfDay(clock.from!, time);
	for (let more = clock.more ?? 0; more > 0; more--) {
		at = nextTimeOfDay(at + MINUTE_MS, time);
	}
	return { clock, at };
};

const pickIsUp = (
	before: StepClock,
	{ held, onClockTid, round }: StepInFront,
	now: number,
	timeZone: string,
): Timed => {
	const isGms = isWaitedFor(onClockTid!);
	const minutes = isGms ? pickTimeOf(g.get("draftPickTime"), round ?? 1) : null;
	const draftClock = g.get("draftClock");
	const hours = isGms ? parseDraftHours(draftClock, timeZone) : undefined;
	let clock = goingBy(
		before,
		isGms ? `${minutes} ${draftClock}` : "cpu",
		now,
		before.since,
	);
	if (held) {
		if (clock.from !== undefined) {
			const { from, used = 0 } = clock;
			clock = {
				...clock,
				from: undefined,
				used: used + draftClockRan(from, now, hours),
			};
		}
		return { clock };
	}
	const { from = now, used = 0, more = 0 } = clock;
	clock = { ...clock, from };
	if (!isGms) {
		return { clock, at: from + g.get("draftCpuSeconds") * 1000 };
	}
	return minutes === null
		? { clock }
		: {
				clock,
				at: draftClockOut(from, minutes * MINUTE_MS * (1 + more) - used, hours),
				opens: draftClockOpens(now, hours),
			};
};

// Undefined: it's no business of draft night's.
export const draftTimed = (
	step: StepInFront,
	clock: StepClock,
	now: number,
	timeZone: string,
): Timed | undefined =>
	step.starts
		? startsAt(clock, now, timeZone)
		: step.onClockTid === undefined
			? undefined
			: pickIsUp(clock, step, now, timeZone);
