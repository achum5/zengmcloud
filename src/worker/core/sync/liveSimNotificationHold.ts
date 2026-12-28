import type { SyncNotification } from "./notifications.ts";

// Push notifications for a game you are WATCHING.
//
// A live sim computes the whole result up front and then animates it, so the
// entire window is force-silent (see afterActionHook). Its news isn't dropped,
// though, as "Sim one game"'s is (you deliberately simmed one game out of a day
// you left unplayed): it's built as the result goes up, and whatever tells of the
// game waits for the end of it in the room (lateNotices.ts).
//
// Only live sims arm this.

// So a device that never reports its playback over (crashed, killed mid-game)
// isn't in one forever.
const HOLD_MAX_MS = 30 * 60 * 1000;

let holdUntil = 0;
const told = new Set<string>();

// Called when a live sim starts, before anything it changed can be drained.
export const beginLiveSimNotificationHold = () => {
	holdUntil = Date.now() + HOLD_MAX_MS;
	told.clear();
};

export const isLiveSimNotificationHoldActive = (): boolean =>
	Date.now() < holdUntil;

export const endLiveSimNotificationHold = () => {
	holdUntil = 0;
};

// Several drains can land inside one playback window (the playback's own
// navigation spawns worker calls that drain the tracker), and each builds its
// notifications from whatever it caught - so the same game summary can be
// produced more than once.
export const untoldInLiveSim = (
	notifications: readonly SyncNotification[],
): SyncNotification[] =>
	notifications.filter(({ title, body }) => {
		const key = `${title}\u0000${body}`;
		const isNew = !told.has(key);
		told.add(key);
		return isNew;
	});
