// WHAT A COMMISSIONER MAY ASK FOR: whatever the device in charge of simming
// could do (common/leagueServer.ts), run here by the game's own calls. The key
// that goes with the ask is from the commissioner's invite; the server keeps
// only its hash.

import { createHash } from "node:crypto";
import type {
	CommissionerAutoPlay,
	CommissionerCall,
	OrderAnswer,
	Said,
} from "../src/common/leagueServer.ts";
import type { Conditions } from "../src/common/types.ts";
import api from "../src/worker/api/index.ts";
import {
	closeClockDay,
	getClockDay,
} from "../src/worker/core/game/clockDay.ts";
import {
	isPlayoffDayAdvanceCall,
	isSimAuthorityLockedCall,
} from "../src/worker/core/sync/actionLabels.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "../src/worker/core/sync/serialize.ts";
import {
	allowCrossingNextSimStop,
	clearCrossingNextSimStop,
} from "../src/worker/core/sync/tradeDeadlineGate.ts";
import type { RoomAutoPlay } from "./autoPlay.ts";
import { asUser, nextOf, type Rest } from "./league.ts";

export const hashOfKey = (key: string) =>
	createHash("sha256").update(key).digest("hex");

export const isCommissioner = (
	key: string | undefined,
	hash: string | undefined,
) => hash !== undefined && key !== undefined && hashOfKey(key) === hash;

// (Room for it beside the league's changes in one save.)
const LONGEST_VALUE = 400_000;

export type Asked = { said: Said[]; goTo?: string };

export const readCall = async (param: unknown) => {
	if (typeof param !== "string") {
		throw new Error("Not a call");
	}
	return deserializeChangeset(
		await decompressSerialized(param),
	) as unknown as CommissionerCall;
};

export const isStop = ({ type, name }: CommissionerCall) =>
	type === "playMenu" && (name === "stop" || name === "stopAuto");

// Why it isn't done, if it isn't: only what the device in charge of simming
// could do, and no sim on top of one part way through.
export const mayNotCall = (
	{ type, name }: CommissionerCall,
	simming: boolean,
) => {
	if (
		!isSimAuthorityLockedCall(type, name) ||
		// (Watched as it's played: a device's own.)
		(type === "actions" && name === "liveGame") ||
		!Object.hasOwn((api as any)[type] ?? {}, name)
	) {
		return "The league's server doesn't do that.";
	}
	if (simming && isPlayoffDayAdvanceCall(type, name)) {
		return "A sim is already running.";
	}
};

// Runs it, for what it gives back (answer) and has to say.
export const runCall = async (
	{ type, name, param, tid, sid, crossing }: CommissionerCall,
	asked: Asked,
) => {
	if (crossing) {
		allowCrossingNextSimStop();
	}
	try {
		return await asUser({ tid, sid }, () =>
			(api as any)[type][name](param, { asked } satisfies Conditions),
		);
	} finally {
		clearCrossingNextSimStop();
	}
};

export const answerWith = async (
	value: unknown,
	{ said, goTo }: Asked,
): Promise<OrderAnswer> => {
	const packed =
		value === undefined
			? undefined
			: await compressSerialized(serializeChangeset(value as any));
	return {
		ok: true,
		...(packed !== undefined && packed.length < LONGEST_VALUE
			? { value: packed }
			: {}),
		...(said.length > 0 ? { said } : {}),
		...(goTo === undefined ? {} : { goTo }),
	};
};

// A sim of many days on its way, and whose it is.
export type LongSim = { rest: Rest; tid?: number; sid?: number };

export const nextDayOf = ({ rest, ...user }: LongSim, asked: Asked) => {
	const run = nextOf(rest, { asked });
	return run && (() => asUser(user, run));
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
