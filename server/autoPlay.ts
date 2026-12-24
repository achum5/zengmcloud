// AUTO PLAY, RUN BY THE SERVER: what the schedule has due, and when to look
// next. The same rules as a device's (src/ui/util/autoPlayScheduler.ts), from
// the same planning (scheduleTime.ts, leagueClock.ts) - but a device sits up
// with timers, and the server is asleep in between. So what a device keeps in
// memory is in the room (RoomAutoPlay), and each look says when the next one
// is.

import { PHASE } from "../src/common/constants.ts";
import {
	clockBlockAt,
	clockReaches,
	planClock,
	type ClockTurn,
	type LeagueClock,
} from "../src/common/leagueClock.ts";
import {
	nextFireForRule,
	pastDeadline,
	summarizeRule,
	type AutoPlayAmount,
	type ScheduleRule,
} from "../src/common/scheduleTime.ts";
import { parseCourt3DSpeed } from "../src/common/court3dSpeeds.ts";
import type { Conditions, SyncedAutoPlay } from "../src/common/types.ts";
import {
	getClockDay,
	closeClockDay,
	simTips,
} from "../src/worker/core/game/clockDay.ts";
import playMenu from "../src/worker/api/playMenu.ts";
import { team } from "../src/worker/core/index.ts";
import { g } from "../src/worker/util/index.ts";

export type RoomAutoPlay = {
	enabled: boolean;
	rules: ScheduleRule[];
	// Whose clock the rules' times and days are on (an IANA name).
	timeZone: string;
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
};

export type Look = {
	autoPlay: RoomAutoPlay;
	// For the league mates' devices.
	shown: SyncedAutoPlay;
	due?: Due;
	// When to look again (undefined: when something changes).
	next?: number;
};

const conditions = {} as Conditions;
const ARRIVED_MS = 250;

const PLAYABLE = new Set<number>([
	PHASE.REGULAR_SEASON,
	PHASE.AFTER_TRADE_DEADLINE,
	PHASE.FREE_AGENCY,
]);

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
	{ enabled, rules }: RoomAutoPlay,
	more: Pick<SyncedAutoPlay, "nextRunAt"> &
		Partial<Pick<SyncedAutoPlay, "clock" | "waitsFor">>,
): SyncedAutoPlay => {
	const on = rules.filter((rule) => rule.enabled);
	return enabled
		? {
				enabled: true,
				rules: on.map(summarizeRule),
				scheduleRules: on,
				...more,
			}
		: { enabled: false, nextRunAt: undefined, rules: [], scheduleRules: [] };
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
	// (The rules' "7:00 PM" is their maker's, not the server's.)
	process.env.TZ = autoPlay.timeZone;

	const off = (paused: string): Look => {
		const stopped = {
			enabled: false,
			rules: autoPlay.rules,
			timeZone: autoPlay.timeZone,
			paused,
		};
		return {
			autoPlay: stopped,
			shown: shownAs(stopped, { nextRunAt: undefined }),
		};
	};
	if (!autoPlay.enabled) {
		return { autoPlay, shown: shownAs(autoPlay, { nextRunAt: undefined }) };
	}

	const { rules } = autoPlay;
	const phase = g.get("phase");
	const afterDeadline = pastDeadline(phase);
	const onClock =
		__SPORT === "basketball" && rules.some((rule) => rule.mode === "clock");
	if (!PLAYABLE.has(phase) && !(onClock && phase === PHASE.PLAYOFFS)) {
		return off("The league is between seasons.");
	}

	const day = onClock ? await getClockDay() : undefined;
	if (!day) {
		// A countdown: the fire waited for, once its moment comes.
		const fire = nextFire(rules, now, afterDeadline);
		const at = autoPlay.nextRunAt ?? fire?.at;
		if (at === undefined) {
			return off("No active schedule rules.");
		}
		const amount = fire?.amount ?? "day";
		const numDays = fire?.numDays ?? 1;
		if (at <= now + ARRIVED_MS) {
			// (Run late, the ones missed since aren't run on top of it.)
			const after = {
				...autoPlay,
				turn: undefined,
				nextRunAt: nextFire(rules, now + ARRIVED_MS, afterDeadline)?.at,
			};
			return {
				autoPlay: after,
				shown: shownAs(after, { nextRunAt: after.nextRunAt }),
				due: {
					key: `fire:${at}`,
					at,
					run: () =>
						amount === "days"
							? playMenu.days(numDays, conditions)
							: playMenu[amount](undefined, conditions),
				},
			};
		}
		const waiting = { ...autoPlay, turn: undefined, nextRunAt: at };
		return {
			autoPlay: waiting,
			shown: shownAs(waiting, { nextRunAt: at }),
			next: at,
		};
	}

	const { turn, step, clock } = planClock({
		now,
		day,
		turn: autoPlay.turn,
		blockAt: (at) => clockBlockAt(rules, at, afterDeadline),
	});
	const planned = { ...autoPlay, turn, nextRunAt: undefined };
	const shown = shownAs(planned, {
		nextRunAt: clock?.closesAt,
		...(clock ? { clock } : {}),
		...(day.waits ? { waitsFor: day.waits.tids } : {}),
	});
	if (step.type === "wait") {
		return { autoPlay: planned, shown, next: step.until };
	}
	if (step.type === "close" || !clock) {
		return {
			autoPlay: planned,
			shown,
			due: {
				key: `close:${day.key}`,
				at: clock?.closesAt ?? now,
				run: () => closeClockDay(day.key, conditions),
			},
		};
	}
	// (One tip at a time, each at its own moment, however late the server is.)
	const through = Math.min(...day.tips);
	return {
		autoPlay: planned,
		shown,
		due: {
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
