// WHAT TIME IT IS IN THE ROOM.
//
// Everything on the league's clock - when a game tips, how far on it is, when
// its result may show - is worked out on each device from the time, so the
// devices have to have the same time (common/roomClock.ts). This device asks
// the server for it on every connect, when it wakes, when its own clock jumps
// and once an hour, and keeps how far out its clock was with the league, so
// it's right from the moment the league is next opened, connection or not.

import {
	getRoomClockOffset,
	measuredOffset,
	setRoomClockOffset,
} from "../../../common/roomClock.ts";
import type { League } from "../../../common/types.ts";
import { syncDebugLog } from "./debugLog.ts";

const CHECK_MS = 60 * 60_000;
// Not asked again this soon, whatever says to (but for a jump of the clock).
const LEAST_MS = 10 * 60_000;
// After a try that failed.
const RETRY_MS = 20_000;
// Longer than anything between two looks at both clocks can account for.
const JUMP_MS = 2000;

type ServerTime = { sentAt: number; heardAt: number; serverAt: number };

export const createRoomClockCheck = ({
	ask,
	onChange,
	now = Date.now,
	steady = () => performance.now(),
}: {
	// The server's time, asked over the current connection; undefined: there's
	// none, or it can't say.
	ask: () => Promise<ServerTime | undefined>;
	onChange: (offset: number) => void;
	now?: () => number;
	// Time that nobody sets: only how much of it goes by means anything.
	steady?: () => number;
}) => {
	let nextAt = -Infinity;
	let askedAt = -Infinity;
	let asking = false;
	// (This device's clock against the steady one.)
	let apart: number | undefined;

	const check = async () => {
		if (asking) {
			return;
		}
		asking = true;
		askedAt = steady();
		nextAt = askedAt + RETRY_MS;
		try {
			const heard = await ask();
			if (heard) {
				nextAt = askedAt + CHECK_MS;
				const was = getRoomClockOffset();
				const offset = measuredOffset(was, heard);
				if (offset !== was) {
					syncDebugLog("clock:set", { was, offset });
					onChange(offset);
				}
			}
		} catch {
			// Not now; the next tick past nextAt.
		} finally {
			asking = false;
		}
	};

	return {
		// A new connection: asked at once.
		connected: () => check(),
		// Every few seconds while connected.
		tick: () => {
			const at = steady();
			const was = apart;
			apart = now() - at;
			const jumped = was !== undefined && Math.abs(apart - was) > JUMP_MS;
			if (jumped || at >= nextAt) {
				return check();
			}
		},
		// The app is back in front.
		woke: () => {
			if (steady() - askedAt >= LEAST_MS) {
				return check();
			}
		},
	};
};

// As the league is opened, before anything of it is read. (Out of a room this
// device's own clock is the league's.)
export const loadRoomClock = (
	league: Pick<League, "syncCode" | "syncClockOffset"> | undefined,
) => {
	const offset = league?.syncCode ? (league.syncClockOffset ?? 0) : 0;
	setRoomClockOffset(offset);
	return offset;
};
