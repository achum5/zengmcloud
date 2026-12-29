// AUTO PLAY, RUN BY THE SERVER: what the schedule has due, and when to look
// next. The same rules as a device's (src/ui/util/autoPlayScheduler.ts), from
// the same planning (scheduleTime.ts, leagueClock.ts) - but a device sits up
// with timers, and the server is asleep in between. So what a device keeps in
// memory is in the room (RoomAutoPlay), and each look says when the next one
// is.

import { PHASE, PHASE_TEXT } from "../src/common/constants.ts";
import {
	clockBlockAt,
	clockReaches,
	goesAtOnce,
	planClock,
	type ClockTurn,
	type LeagueClock,
} from "../src/common/leagueClock.ts";
import {
	collegeAtOnce,
	nextFireForRule,
	pastDeadline,
	stopsAtPlayoffs,
	summarizeRule,
	type AutoPlayAmount,
	type ScheduleRule,
} from "../src/common/scheduleTime.ts";
import { parseCourt3DSpeed } from "../src/common/court3dSpeeds.ts";
import type {
	Conditions,
	StepLimits,
	SyncedAutoPlay,
} from "../src/common/types.ts";
import { setNobodyWaitsFor } from "../src/worker/core/sync/absentGms.ts";
import {
	stepInFront,
	type StepInFront,
} from "../src/worker/core/sync/draftReady.ts";
import {
	getClockDay,
	closeClockDay,
	simTips,
} from "../src/worker/core/game/clockDay.ts";
import {
	getPendingSimStop,
	refreshRoomReadyForStop,
	roomLeftStopToSim,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import playMenu from "../src/worker/api/playMenu.ts";
import { team } from "../src/worker/core/index.ts";
import { g } from "../src/worker/util/index.ts";
import { draftTimed } from "./draftClock.ts";
import {
	clockOf,
	goesOnAt,
	limitOf,
	missedIn,
	OFFSEASON_STEPS,
	readLimits,
	type Missed,
	type StepClock,
} from "./steps.ts";

export type RoomAutoPlay = {
	enabled: boolean;
	rules: ScheduleRule[];
	// Whose clock the rules' times and days are on (an IANA name).
	timeZone: string;
	limits?: StepLimits;
	// What it waits for people at.
	step?: StepClock;
	// The real clock's day and its stretch of time.
	turn?: ClockTurn;
	// Off the real clock: the fire waited for.
	nextRunAt?: number;
	// Why it isn't running.
	paused?: string;
	// What is due can't be simmed yet, and why.
	held?: string;
};

export type Due = {
	// What it is, the same every time it is looked at.
	key: string;
	// The moment it was due. A move sent before it goes first.
	at: number;
	run: () => Promise<void>;
	// Auto play once it has run, and what the devices are told of it then, if
	// it was auto play's.
	after?: Pick<Look, "autoPlay" | "shown">;
	// Who it was waiting for, and does without.
	missed?: Missed;
};

export type Look = {
	autoPlay: RoomAutoPlay;
	// For the league mates' devices.
	shown: SyncedAutoPlay;
	due?: Due;
	// When to look again (undefined: when something changes).
	next?: number;
	// It waits for something a GM does: a roster put right, a ready-up, a game
	// of their own.
	waiting?: boolean;
	// There's a time limit: the game decides for whoever doesn't by then
	// (decisionsFor).
	inTime?: { since?: number };
};

const conditions = {} as Conditions;
const ARRIVED_MS = 250;
// How long till it looks for itself whether what it waits for has happened (a
// device that did something about it wakes it at once).
const LOOK_AGAIN_MS = 10 * 60_000;

const nextFire = (
	rules: ScheduleRule[],
	now: number,
	afterDeadline: boolean,
) => {
	let best: { at: number; amount: AutoPlayAmount; numDays: number } | undefined;
	for (const rule of rules) {
		const at = nextFireForRule(rule, new Date(now), afterDeadline);
		if (at !== undefined && (best === undefined || at < best.at)) {
			best = { at, amount: rule.amount, numDays: rule.numDays };
		}
	}
	return best;
};

const shownAs = (
	{ enabled, rules, limits, timeZone, paused, held }: RoomAutoPlay,
	more: Pick<SyncedAutoPlay, "nextRunAt"> &
		Partial<Pick<SyncedAutoPlay, "clock" | "waitsFor" | "step">> = {
		nextRunAt: undefined,
	},
): SyncedAutoPlay => {
	const why = enabled ? held : paused;
	return {
		enabled,
		rules: rules.map(summarizeRule),
		// (Off or not: they are what its page shows to start again.)
		scheduleRules: rules,
		limits: readLimits(limits),
		timeZone,
		...(why === undefined ? {} : { paused: why }),
		...more,
	};
};

// The same schedule with what is due held up.
export const heldUp = (
	{ autoPlay, shown }: Pick<Look, "autoPlay" | "shown">,
	held: string,
) => ({
	autoPlay: { ...autoPlay, held },
	shown: { ...shown, paused: held },
});

// The stop in front of the league that not every team has readied up for.
const stopInFront = async () => {
	const phase = g.get("phase");
	if (phase !== PHASE.REGULAR_SEASON && phase !== PHASE.AFTER_TRADE_DEADLINE) {
		return undefined;
	}
	const stop = await getPendingSimStop();
	if (!stop) {
		return undefined;
	}
	await refreshRoomReadyForStop(true);
	return roomLeftStopToSim(stop) ? undefined : stop;
};

// The league with something else than a day of games in front of it.
const lookAtStep = (
	{ step: before, ...autoPlay }: RoomAutoPlay,
	step: StepInFront,
	now: number,
): Look => {
	const known = clockOf(before, step.key, now);
	const { clock, at, opens }: NonNullable<ReturnType<typeof draftTimed>> =
		draftTimed(step, known, now, autoPlay.timeZone) ?? {
			clock: known,
			at: goesOnAt(step, known, readLimits(autoPlay.limits)),
		};
	const planned = { ...autoPlay, step: clock };
	const look: Look = {
		autoPlay: planned,
		shown: shownAs(planned, {
			nextRunAt: at,
			...(at === undefined
				? {}
				: {
						step: {
							key: step.key,
							till: at,
							...(step.starts ? { starts: step.starts } : {}),
							...(opens === undefined ? {} : { opens }),
						},
					}),
		}),
		waiting: true,
	};
	if (at === undefined || at > now + ARRIVED_MS) {
		return { ...look, next: at };
	}
	return {
		...look,
		due: {
			key: `step:${step.key}`,
			at,
			run: step.run,
			after: { autoPlay, shown: shownAs(autoPlay) },
			missed: missedIn(step, clock.since),
		},
	};
};

// Why a day can't be simmed: a GM's roster is over or under.
export const whyHeld = async () =>
	(await team.checkRosterSizes("user")) ?? "The game couldn't sim it.";

export const look = async (
	room: RoomAutoPlay | undefined,
	now: number,
): Promise<Look | undefined> => {
	if (!room) {
		return undefined;
	}
	const { held: _held, ...autoPlay } = room;
	const looked = await lookAt(autoPlay, now);
	const { enabled, limits, step } = looked.autoPlay;
	return {
		...looked,
		...(enabled && readLimits(limits).step !== null
			? { inTime: { since: step?.since } }
			: {}),
	};
};

const lookAt = async (autoPlay: RoomAutoPlay, now: number): Promise<Look> => {
	// (The rules' "7:00 PM" is their maker's, not the server's.)
	process.env.TZ = autoPlay.timeZone;

	const off = (paused: string): Look => {
		const stopped = {
			enabled: false,
			rules: autoPlay.rules,
			limits: autoPlay.limits,
			timeZone: autoPlay.timeZone,
			paused,
		};
		return { autoPlay: stopped, shown: shownAs(stopped) };
	};
	if (!autoPlay.enabled) {
		return { autoPlay, shown: shownAs(autoPlay) };
	}

	const limits = readLimits(autoPlay.limits);
	const phase = g.get("phase");
	if (phase === PHASE.PLAYOFFS && stopsAtPlayoffs(autoPlay.rules)) {
		return off("Regular season over.");
	}
	const step = await stepInFront();
	if (
		OFFSEASON_STEPS.has(phase) &&
		!(phase === PHASE.FREE_AGENCY && limits.faDay === null)
	) {
		return step
			? lookAtStep(
					{ ...autoPlay, turn: undefined, nextRunAt: undefined },
					step,
					now,
				)
			: off(`Reached ${PHASE_TEXT[phase]}.`);
	}
	if (phase === PHASE.EXPANSION_DRAFT) {
		return off(`Reached ${PHASE_TEXT[phase]}.`);
	}

	// Days of games. What a day waits for has a time limit too, and the first
	// thing played once that is up is played without whoever hasn't done theirs.
	const { step: before, ...rest } = autoPlay;
	const stop = phase === PHASE.FREE_AGENCY ? undefined : step;
	if (!stop) {
		return phase === PHASE.PLAYOFFS
			? lookAtNight(autoPlay, limits, now, off)
			: lookAtDay(rest, now, off);
	}
	const clock = clockOf(before, stop.key, now);
	const till = limitOf(clock, limits);
	if (till === undefined || now < till - ARRIVED_MS) {
		const look = await lookAtDay({ ...rest, step: clock }, now, off);
		return till === undefined || !look.autoPlay.enabled
			? look
			: {
					...look,
					shown: { ...look.shown, step: { key: stop.key, till } },
					next: Math.min(look.next ?? Infinity, till),
				};
	}
	const missed = missedIn(stop, clock.since);
	if (stop.dayStop) {
		setNobodyWaitsFor("anybody");
		const look = await lookAtDay({ ...rest, step: clock }, now, off);
		return look.due ? { ...look, due: { ...look.due, missed } } : look;
	}
	// (No games are played as the trade deadline passes.)
	return {
		autoPlay: rest,
		shown: shownAs(rest),
		due: {
			key: `step:${stop.key}`,
			at: till,
			run: stop.run,
			missed,
			after: { autoPlay: rest, shown: shownAs(rest) },
		},
	};
};

const onRealClock = ({ rules }: RoomAutoPlay) =>
	__SPORT === "basketball" && rules.some((rule) => rule.mode === "clock");

// A playoff night waits for the GMs' own games, up to the time limit.
const lookAtNight = async (
	{ step: before, ...autoPlay }: RoomAutoPlay,
	limits: StepLimits,
	now: number,
	off: (paused: string) => Look,
): Promise<Look> => {
	// (Of basketball only.)
	const night = await getClockDay();
	const { waits } = night ?? {};
	if (!night || !waits) {
		return lookAtDay(autoPlay, now, off);
	}
	const key = `night:${night.key}`;
	const { turn } = autoPlay;
	const isOn = turn?.key === night.key && !turn.done;
	const clock =
		before?.key === key
			? before
			: onRealClock(autoPlay)
				? // (Of its own stretch of time on.)
					isOn
					? { key, since: turn.opensAt }
					: undefined
				: { key, since: now };
	const limit = clock && limitOf(clock, limits);
	const till =
		limit === undefined
			? undefined
			: Math.max(limit, isOn ? turn.closesAt : (autoPlay.nextRunAt ?? 0));
	const planned = { ...autoPlay, step: clock };
	const isWaiting = waits.live || waits.tids.length > 0;
	if (!isWaiting || till === undefined || now < till - ARRIVED_MS) {
		const look = await lookAtDay(planned, now, off, isWaiting);
		return till === undefined || !isWaiting
			? look
			: {
					...look,
					shown: { ...look.shown, step: { key, till } },
					next: Math.min(look.next ?? Infinity, till),
				};
	}
	const missed: Missed = {
		what: key,
		since: clock!.since,
		tids: waits.tids,
	};
	setNobodyWaitsFor("anybody");
	if (waits.live) {
		// (One being played this very minute is played out.)
		return lookAtDay(planned, now, off, true);
	}
	const after = {
		...autoPlay,
		nextRunAt: undefined,
		turn: turn && { ...turn, done: true },
	};
	return {
		autoPlay: planned,
		shown: shownAs(planned),
		due: {
			key: `close:${night.key}`,
			at: till,
			run: () => closeClockDay(night.key, conditions),
			missed,
			after: { autoPlay: after, shown: shownAs(after) },
		},
	};
};

// What the schedule has the league do with the day in front of it. (`waits`:
// it's a playoff night that isn't over for everybody.)
const lookAtDay = async (
	autoPlay: RoomAutoPlay,
	now: number,
	off: (paused: string) => Look,
	waits = false,
): Promise<Look> => {
	const { rules } = autoPlay;
	const phase = g.get("phase");
	const afterDeadline = pastDeadline(phase);
	const realClock = onRealClock(autoPlay);
	const day =
		realClock || collegeAtOnce(rules) ? await getClockDay() : undefined;
	const atOnce = !!day && goesAtOnce(day, rules);
	if (!day || (!realClock && !atOnce)) {
		// A countdown: the fire waited for, once its moment comes.
		const fire = nextFire(rules, now, afterDeadline);
		const at = autoPlay.nextRunAt ?? fire?.at;
		if (at === undefined) {
			return off("No active schedule rules.");
		}
		const amount = phase === PHASE.PLAYOFFS ? "day" : (fire?.amount ?? "day");
		const numDays = fire?.numDays ?? 1;
		const waitTill = (nextRunAt: number | undefined) => {
			const waiting = { ...autoPlay, turn: undefined, nextRunAt };
			return { autoPlay: waiting, shown: shownAs(waiting, { nextRunAt }) };
		};
		if (at > now + ARRIVED_MS) {
			return { ...waitTill(at), next: at };
		}
		if (waits) {
			const waiting = waitTill(at);
			return {
				...waiting,
				shown: {
					...waiting.shown,
					waitsFor: (await getClockDay())?.waits?.tids ?? [],
				},
				waiting: true,
				next: now + LOOK_AGAIN_MS,
			};
		}
		// (Run late, the ones missed since aren't run on top of it.)
		const after = waitTill(
			nextFire(rules, now + ARRIVED_MS, afterDeadline)?.at,
		);
		if (await stopInFront()) {
			// Everybody readies up first, and then it's the next one's.
			return { ...after, next: after.autoPlay.nextRunAt };
		}
		return {
			...waitTill(at),
			due: {
				key: `fire:${at}`,
				at,
				run: () =>
					amount === "days"
						? playMenu.days(numDays, conditions)
						: playMenu[amount](undefined, conditions),
				after,
			},
		};
	}

	const { turn, step, clock } = planClock({
		now,
		day,
		turn: autoPlay.turn,
		atOnce,
		blockAt: (at) => clockBlockAt(rules, at, afterDeadline),
	});
	const planned = {
		...autoPlay,
		turn,
		nextRunAt: realClock ? undefined : autoPlay.nextRunAt,
	};
	const shown = shownAs(planned, {
		nextRunAt: clock?.closesAt,
		...(clock && realClock ? { clock } : {}),
		...(day.waits ? { waitsFor: day.waits.tids } : {}),
	});
	if (step.type === "wait") {
		// (A playoff night at its end waits for the GMs' own games.)
		const waiting = day.atStop || (!!day.waits && step.until === undefined);
		return {
			autoPlay: planned,
			shown,
			waiting,
			next: waiting
				? Math.min(step.until ?? Infinity, now + LOOK_AGAIN_MS)
				: step.until,
		};
	}
	const after = { autoPlay: planned, shown };
	if (step.type === "close" || !clock) {
		return {
			...after,
			due: {
				key: `close:${day.key}`,
				at: atOnce ? now : (clock?.closesAt ?? now),
				run: () => closeClockDay(day.key, conditions),
				after,
			},
		};
	}
	// (One tip at a time, each at its own moment, however late the server is.)
	const through = Math.min(...day.tips);
	return {
		...after,
		due: {
			after,
			key: `tip:${day.key}:${through}`,
			at: clockReaches(clock as LeagueClock, through),
			run: () =>
				simTips(
					{
						key: day.key,
						through,
						clock: clock as LeagueClock,
						speed3d: parseCourt3DSpeed(
							rules.find((rule) => rule.mode === "clock")?.speed3d,
						),
					},
					conditions,
				),
		},
	};
};
