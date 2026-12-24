// WHAT A COMMISSIONER SETS GOING: a sim of many days, and auto play.

import type { CommissionerAutoPlay } from "../src/common/leagueServer.ts";
import {
	closeClockDay,
	getClockDay,
} from "../src/worker/core/game/clockDay.ts";
import type { RoomAutoPlay } from "./autoPlay.ts";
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
	autoPlay.rules.some((rule) => rule.mode === "clock");

// Auto play as a commissioner has set it. What it was in the middle of goes on
// where it can (planClock).
export const setSchedule = (
	before: RoomAutoPlay | undefined,
	{ enabled, rules, timeZone }: CommissionerAutoPlay,
): RoomAutoPlay => {
	if (
		typeof enabled !== "boolean" ||
		!Array.isArray(rules) ||
		rules.length === 0 ||
		rules.length > 50
	) {
		throw new Error("Not a schedule");
	}
	// (Throws for one that isn't.)
	new Intl.DateTimeFormat("en-US", { timeZone });
	const after: RoomAutoPlay = { enabled, rules, timeZone };
	return onClock(before) && onClock(after)
		? { ...after, turn: before!.turn }
		: after;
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
