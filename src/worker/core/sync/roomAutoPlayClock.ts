import type { SyncedAutoPlay } from "../../../common/types.ts";
import { roomNow } from "../../../common/roomClock.ts";

// The room's auto play, as published by whichever device is running it - kept
// by connect.ts from the room's auto-play doc. Undefined when nobody is
// auto-playing.
//
// Its own module so the ready-up evaluator (draftReady.ts) and the league
// glance (glance.ts) can read it without importing connect.ts, which imports
// them.
let roomAutoPlay: SyncedAutoPlay | undefined;
// Whether the room has said anything yet since this device connected: until
// it has, "undefined" means "not heard", not "nobody is auto-playing".
let heard = false;

export const setRoomAutoPlay = (autoPlay: SyncedAutoPlay | undefined) => {
	roomAutoPlay = autoPlay;
	heard = true;
};

// Out of the room: nothing known any more.
export const clearRoomAutoPlay = () => {
	roomAutoPlay = undefined;
	heard = false;
};

export const getRoomAutoPlay = () => roomAutoPlay;

export const roomAutoPlayHeard = () => heard;

// How long past its time a sim the timer hasn't run is still on its way.
export const TIMER_OVERDUE_GRACE_MS = 60_000;

// Whether the room's auto play ends the days, on its real clock: a day whose
// last game is played early stays open till the clock's midnight. Not one
// that's stopped answering, long past its time - the day ends with its last
// game then, as ever. (A playoff night goes on past its time, as long as it
// takes: its last game may be the one it waited for.)
export const roomClockEndsDay = (now: number = roomNow()) =>
	!!roomAutoPlay?.enabled &&
	roomAutoPlay.clock !== undefined &&
	roomAutoPlay.nextRunAt !== undefined &&
	(roomAutoPlay.waitsFor !== undefined ||
		now < roomAutoPlay.nextRunAt + TIMER_OVERDUE_GRACE_MS);

// When the room's auto play is next due to fire.
export const getRoomAutoPlayNextRunAt = () =>
	typeof roomAutoPlay?.nextRunAt === "number"
		? roomAutoPlay.nextRunAt
		: undefined;
