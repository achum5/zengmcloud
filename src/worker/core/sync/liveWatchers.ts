import { idb } from "../../db/index.ts";
import { g, toUI } from "../../util/index.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { MpLiveWatcher } from "../../../common/types.ts";
import type { LiveWatchEntry, SyncTransport } from "./types.ts";

// WHO IS WATCHING YOUR LIVE SIM. Every device following a league mate's live
// sim beats its team onto one room doc (control/liveWatchers, keyed by device),
// and clears it when it stops; the device simming watches that doc while it
// broadcasts and shows the watching teams' logos on the live game.
//
// Liveness is judged on the SIMMER's clock: an entry counts from the moment
// its beat is seen to change, never by comparing the watcher's own clock with
// this one's (phones' clocks are minutes apart). A watcher that vanished
// without clearing its entry - a tab closed, a dead connection - drops off
// once its beats stop.

// How often a watching device re-stamps its entry, and how long the simmer
// counts one without a fresh beat (two beats missed, and some).
export const WATCH_BEAT_MS = 20_000;
export const WATCH_STALE_MS = 50_000;

type Watch = { gid: number; startedAt: number };

type Heard = { at: number; heardAt: number; entry: LiveWatchEntry };

const validEntry = (e: unknown): e is LiveWatchEntry =>
	!!e &&
	typeof e === "object" &&
	typeof (e as any).gid === "number" &&
	typeof (e as any).startedAt === "number" &&
	typeof (e as any).tid === "number" &&
	typeof (e as any).at === "number";

// Fold one snapshot of the doc into what this device has heard, by its own
// clock: an entry whose beat changed was heard now; one gone or cleared is
// forgotten. Returns the new map (the old one is not changed).
export const foldWatchSnapshot = (
	heard: ReadonlyMap<string, Heard>,
	entries: Record<string, unknown>,
	now: number,
): Map<string, Heard> => {
	const next = new Map<string, Heard>();
	for (const [id, entry] of Object.entries(entries)) {
		if (!validEntry(entry)) {
			continue;
		}
		const was = heard.get(id);
		next.set(
			id,
			was && was.at === entry.at
				? { ...was, entry }
				: { at: entry.at, heardAt: now, entry },
		);
	}
	return next;
};

// The teams watching `watch` right now: fresh entries for this broadcast,
// not this device's own, each team once, in the order first heard.
export const watchingTids = (
	heard: ReadonlyMap<string, Heard>,
	watch: Watch,
	selfId: string,
	now: number,
): number[] => {
	const rows = [...heard.entries()]
		.filter(
			([id, h]) =>
				id !== selfId &&
				h.entry.gid === watch.gid &&
				h.entry.startedAt === watch.startedAt &&
				now - h.heardAt < WATCH_STALE_MS,
		)
		.sort((a, b) => a[1].heardAt - b[1].heardAt);
	const tids: number[] = [];
	for (const [, h] of rows) {
		if (!tids.includes(h.entry.tid)) {
			tids.push(h.entry.tid);
		}
	}
	return tids;
};

let transport: SyncTransport | undefined;
let selfId = "";

// Watching side: what this device last told the room.
let published: (Watch & { tid: number }) | undefined;
let lastBeatAt = 0;

// Simming side.
let hosting: Watch | undefined;
let unsubscribe: (() => void) | undefined;
let heard = new Map<string, Heard>();
let pushedKey = "[]";

const pushWatchers = async (tids: number[]) => {
	const key = JSON.stringify(tids);
	if (key === pushedKey) {
		return;
	}
	pushedKey = key;
	const watchers: MpLiveWatcher[] = [];
	for (const tid of tids) {
		try {
			const t = await idb.cache.teams.get(tid);
			if (t) {
				watchers.push({
					tid,
					abbrev: t.abbrev,
					name: `${t.region} ${t.name}`,
					imgURL: t.imgURL,
					imgURLSmall: t.imgURLSmall,
				});
			}
		} catch {
			// (A team that can't be read is left out, nothing more.)
		}
	}
	void toUI("updateLocal", [{ mpLiveWatchers: watchers }]);
};

const recompute = () => {
	void pushWatchers(
		hosting ? watchingTids(heard, hosting, selfId, Date.now()) : [],
	);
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
	hosting = undefined;
	heard = new Map();
	published = undefined;
	lastBeatAt = 0;
	transport = undefined;
	void pushWatchers([]);
};

// This device's part, re-stated on every health tick and whenever it changes:
// the broadcast it is watching (undefined: none), and the one it is simming.
export const noteLiveWatching = ({
	watching,
	simming,
}: {
	watching: Watch | undefined;
	simming: Watch | undefined;
}) => {
	const t = transport;
	if (!t) {
		return;
	}

	// Watching: beat now and then, clear once when it stops.
	if (t.publishLiveWatch) {
		const now = Date.now();
		if (watching) {
			let tid: number | undefined;
			try {
				tid = g.get("userTid");
			} catch {
				// (g mid-reload: next tick.)
			}
			if (tid !== undefined) {
				const same =
					published !== undefined &&
					published.gid === watching.gid &&
					published.startedAt === watching.startedAt &&
					published.tid === tid;
				if (!same || now - lastBeatAt >= WATCH_BEAT_MS) {
					published = { ...watching, tid };
					lastBeatAt = now;
					t.publishLiveWatch({ ...watching, tid, at: now }).catch((error) => {
						syncDebugLog("liveWatch:publish-failed", {
							error: String(error),
						});
					});
				}
			}
		} else if (published) {
			published = undefined;
			lastBeatAt = 0;
			t.publishLiveWatch(null).catch(() => {});
		}
	}

	// Simming: watch the doc only while broadcasting.
	const changed =
		simming?.gid !== hosting?.gid || simming?.startedAt !== hosting?.startedAt;
	hosting = simming
		? { gid: simming.gid, startedAt: simming.startedAt }
		: undefined;
	if (hosting && !unsubscribe && t.subscribeLiveWatchers) {
		unsubscribe = t.subscribeLiveWatchers((entries) => {
			heard = foldWatchSnapshot(heard, entries, Date.now());
			recompute();
		});
	} else if (!hosting && unsubscribe) {
		unsubscribe();
		unsubscribe = undefined;
		heard = new Map();
	}
	if (changed || hosting) {
		recompute();
	}
};
