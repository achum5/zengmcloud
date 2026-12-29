// WHAT A COMMISSIONER SETS GOING: a sim of many days, and auto play.

import { PHASE } from "../src/common/constants.ts";
import type { CommissionerAutoPlay } from "../src/common/leagueServer.ts";
import { readRule, stopsAtPlayoffs } from "../src/common/scheduleTime.ts";
import {
	closeClockDay,
	getClockDay,
} from "../src/worker/core/game/clockDay.ts";
import { g } from "../src/worker/util/index.ts";
import type { RoomAutoPlay } from "./autoPlay.ts";
import { readLimits } from "./steps.ts";
import type { Asked } from "./calls.ts";
import { asUser, nextOf, type Rest, type User } from "./league.ts";

// A sim of many days on its way, and whose it is.
export type LongSim = User & { rest: Rest };

export const nextDayOf = ({ rest, ...user }: LongSim, asked: Asked) => {
	const run = nextOf(rest, { asked });
	return (
		run &&
		(async () => {
			await asUser(user, run);
		})
	);
};

const onClock = (autoPlay: RoomAutoPlay | undefined) =>
	autoPlay?.enabled === true &&
	autoPlay.rules.some((rule) => rule.mode === "clock") &&
	// (Which turns it off: autoPlay.ts.)
	!(g.get("phase") === PHASE.PLAYOFFS && stopsAtPlayoffs(autoPlay.rules));

// Auto play as a commissioner has set it. What it was in the middle of goes on
// where it can (planClock).
export const setSchedule = (
	before: RoomAutoPlay | undefined,
	{ enabled, rules: asked, limits, timeZone }: CommissionerAutoPlay,
): RoomAutoPlay => {
	const rules =
		Array.isArray(asked) && asked.length <= 50
			? asked.flatMap((rule) => readRule(rule) ?? [])
			: [];
	if (
		typeof enabled !== "boolean" ||
		rules.length === 0 ||
		rules.length < asked.length
	) {
		throw new Error("Not a schedule");
	}
	// (Throws for one that isn't.)
	new Intl.DateTimeFormat("en-US", { timeZone });
	const after: RoomAutoPlay = {
		enabled,
		rules,
		limits: readLimits(limits ?? before?.limits),
		timeZone,
	};
	if (enabled && before?.enabled && before.step) {
		after.step = before.step;
	}
	if (onClock(before) && onClock(after)) {
		after.turn = before!.turn;
	}
	return after;
};

// What the league waits for just now gets its time once more. (`key`: what it
// was waiting for on the screen of whoever asks.)
export const withMoreTime = (
	autoPlay: RoomAutoPlay | undefined,
	key: unknown,
): RoomAutoPlay => {
	const { step } = autoPlay ?? {};
	if (!autoPlay?.enabled || !step) {
		throw new Error("Nothing is waiting for anybody right now.");
	}
	if (key !== undefined && key !== step.key) {
		throw new Error("It has gone on since.");
	}
	return { ...autoPlay, step: { ...step, more: (step.more ?? 0) + 1 } };
};

// Off the real clock with a day's games all played: its end isn't coming from
// the clock any more.
export const endHeldDay = async (
	before: RoomAutoPlay | undefined,
	after: RoomAutoPlay,
) => {
	if (onClock(before) && !onClock(after)) {
		const day = await getClockDay();
		// (A playoff night with a game still live ends with the next sim.)
		if (day?.due && !day.waits?.live) {
			await closeClockDay(day.key, {});
		}
	}
};
