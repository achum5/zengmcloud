import type { SyncedAutoPlay } from "../../../common/types.ts";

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

// When the room's auto play is next due to fire.
export const getRoomAutoPlayNextRunAt = () =>
	typeof roomAutoPlay?.nextRunAt === "number"
		? roomAutoPlay.nextRunAt
		: undefined;
