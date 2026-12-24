import { roomNow } from "../../../common/roomClock.ts";
import { g, toUI } from "../../util/index.ts";
import { syncDebugLog } from "./debugLog.ts";
import { onlyWatches, partHere } from "./partHere.ts";
import type { LiveWatchEntry, SyncTransport } from "./types.ts";

// WHO IS WATCHING WHICH LIVE GAME. Each page says which live games it has on
// screen (ui/util/gamesOnScreen.ts) - one, or several side by side, a league
// mate's, one on the league's clock or its own - and the device puts them with
// its team on one room doc (control/liveWatchers, keyed by device). Every
// device reads that doc while a game is live, and shows each game's watching
// teams on it (ui/components/Watchers.tsx), its own among them.
//
// An entry is good for as long as its beats go on: one counts from the moment
// it is seen to change here. (The first time it's seen, a beat already old by
// the room's time was left behind by a device that's gone.) A device that stops
// watching clears its entry; one that vanished drops off once its beats stop.

// How often a watching device re-stamps its entry - every device in the room
// reads each one - and how long one counts without a fresh beat.
export const WATCH_BEAT_MS = 45_000;
export const WATCH_STALE_MS = 100_000;
// A page re-states its games (see gamesOnScreen.ts); one not heard from for
// this long was closed.
const PAGE_STALE_MS = 60_000;

type Heard = { at: number; heardAt: number; entry: LiveWatchEntry };

const validEntry = (e: unknown): e is LiveWatchEntry =>
	!!e &&
	typeof e === "object" &&
	Array.isArray((e as any).gids) &&
	(e as any).gids.every((gid: unknown) => typeof gid === "number") &&
	typeof (e as any).tid === "number" &&
	typeof (e as any).at === "number";

// Fold one snapshot of the doc into what this device has heard, by its own
// clock: an entry whose beat changed was heard now; one gone or cleared is
// forgotten. Returns the new map (the old one is not changed).
export const foldWatchSnapshot = (
	heard: ReadonlyMap<string, Heard>,
	entries: Record<string, unknown>,
	now: number,
	roomTime: number,
): Map<string, Heard> => {
	const next = new Map<string, Heard>();
	for (const [id, entry] of Object.entries(entries)) {
		if (!validEntry(entry)) {
			continue;
		}
		const was = heard.get(id);
		const heardAt =
			was?.at === entry.at
				? was.heardAt
				: was || roomTime - entry.at < WATCH_STALE_MS
					? now
					: -Infinity;
		next.set(id, { at: entry.at, heardAt, entry });
	}
	return next;
};

// The teams watching each of the live games: this device's own and every fresh
// entry's, each team once, in the same order on every device.
export const watchersByGame = ({
	heard,
	live,
	now,
	own,
	selfId,
}: {
	heard: ReadonlyMap<string, Heard>;
	live: readonly number[];
	now: number;
	own: Pick<LiveWatchEntry, "gids" | "tid"> | undefined;
	selfId: string;
}): Record<number, number[]> => {
	const watching = own ? [own] : [];
	for (const [id, h] of heard) {
		if (id !== selfId && now - h.heardAt < WATCH_STALE_MS) {
			watching.push(h.entry);
		}
	}
	const by: Record<number, number[]> = {};
	for (const gid of live) {
		const tids = new Set(
			watching.filter(({ gids }) => gids.includes(gid)).map(({ tid }) => tid),
		);
		if (tids.size > 0) {
			by[gid] = [...tids].sort((a, b) => a - b);
		}
	}
	return by;
};

let transport: SyncTransport | undefined;
let selfId = "";

// The games being played live, as last told.
let live: readonly number[] = [];
// Those on each page of this device.
const pages = new Map<number | undefined, { gids: number[]; at: number }>();

// What this device last told the room.
let published: Pick<LiveWatchEntry, "gids" | "tid"> | undefined;
let lastBeatAt = 0;
// Whether this connection has seen what the room has of it.
let readOwn = false;

let unsubscribe: (() => void) | undefined;
let heard = new Map<string, Heard>();
const NOBODY = "{}";
let pushedKey = NOBODY;

const push = (by: Record<number, number[]>) => {
	const key = JSON.stringify(by);
	if (key !== pushedKey) {
		pushedKey = key;
		void toUI("updateLocal", [{ mpLiveWatchers: by }]);
	}
};

const ownWatch = (now: number): typeof published => {
	// (It shows whose team is watching.)
	if (onlyWatches() && !partHere()?.team) {
		return undefined;
	}
	const gids = new Set<number>();
	for (const [hostID, page] of pages) {
		if (now - page.at >= PAGE_STALE_MS) {
			pages.delete(hostID);
			continue;
		}
		for (const gid of page.gids) {
			if (live.includes(gid)) {
				gids.add(gid);
			}
		}
	}
	if (gids.size === 0) {
		return undefined;
	}
	try {
		return { gids: [...gids].sort((a, b) => a - b), tid: g.get("userTid") };
	} catch {
		// (g mid-reload: next tick.)
		return undefined;
	}
};

const sameWatch = (a: typeof published, b: typeof published) =>
	a?.tid === b?.tid && a?.gids.join() === b?.gids.join();

const update = () => {
	const t = transport;
	if (!t) {
		return;
	}
	const now = Date.now();

	const own = ownWatch(now);
	if (
		t.publishLiveWatch &&
		(!sameWatch(own, published) || (own && now - lastBeatAt >= WATCH_BEAT_MS))
	) {
		published = own;
		lastBeatAt = now;
		t.publishLiveWatch(own ? { ...own, at: roomNow() } : null).catch(
			(error) => {
				syncDebugLog("liveWatch:publish-failed", { error: String(error) });
			},
		);
	}

	// (Nothing to read with no game on.)
	if (live.length > 0 && !unsubscribe) {
		unsubscribe = t.subscribeLiveWatchers?.((entries) => {
			// (Left up by this device before its page was loaded again: said
			// there, so taken down like any other it's no longer on.)
			const left = entries[selfId];
			if (!readOwn && !published && validEntry(left)) {
				published = { gids: left.gids, tid: left.tid };
			}
			readOwn = true;
			heard = foldWatchSnapshot(heard, entries, Date.now(), roomNow());
			update();
		});
	} else if (live.length === 0 && unsubscribe) {
		unsubscribe();
		unsubscribe = undefined;
		heard = new Map();
	}

	push(watchersByGame({ heard, live, now, own, selfId }));
};

export const setupLiveWatchers = (t: SyncTransport, clientId: string) => {
	teardownLiveWatchers();
	transport = t;
	selfId = clientId;
};

export const teardownLiveWatchers = () => {
	if (published && transport?.publishLiveWatch) {
		// (Best effort: a connection already gone lets it lapse instead.)
		transport.publishLiveWatch(null).catch(() => {});
	}
	unsubscribe?.();
	unsubscribe = undefined;
	heard = new Map();
	published = undefined;
	lastBeatAt = 0;
	readOwn = false;
	live = [];
	transport = undefined;
	push({});
};

// The live games there are now: told as they come and go, and on every health
// tick, which keeps the beats going and drops those that stopped.
export const noteLiveGames = (gids: readonly number[]) => {
	live = gids;
	update();
};

// The live games a page has on screen, whenever they change and every so often.
export const setGamesOnScreen = (gids: number[], hostID?: number) => {
	if (gids.length > 0) {
		pages.set(hostID, { gids, at: Date.now() });
	} else {
		pages.delete(hostID);
	}
	update();
};

// (For a page just opened.)
export const refreshLiveWatchers = () => {
	pushedKey = "";
	update();
};
