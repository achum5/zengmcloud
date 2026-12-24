// The play.ts-facing side of the schedule-day sim fence (see
// simDayClaimPolicy.ts for the rule and FirebaseTransport.claimSimDay for the
// transaction). Outside a sync room - or on a transport without the fence -
// every claim is granted locally, so single-player behavior is untouched.

import { g } from "../../util/index.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { syncDebugLog } from "./debugLog.ts";
import { isSingleGameSimLabel } from "./actionLabels.ts";
import { decideSimDayClaim } from "./simDayClaimPolicy.ts";
import { advanceLeaseMs } from "./advanceLease.ts";
import { syncRunId } from "./instanceOwner.ts";
import type { ChangesetEntry, SyncTransport } from "./types.ts";
import { isCollegeGid } from "../../../common/college.ts";

// Generous relative to a day sim (seconds), but short enough that a crashed
// simmer doesn't wedge the room for long. Matches the draft-advance lease.
// Longer with the smart CPU, whose front offices can hold the worker for
// minutes within one day (advanceLease.ts).
const SIM_DAY_LEASE_MS = 90_000;
const simDayLeaseMs = () => advanceLeaseMs(SIM_DAY_LEASE_MS);

// See claimSimDayFence: a hung claim must fail, not freeze the sim.
const CLAIM_TIMEOUT_MS = 10_000;
const withClaimTimeout = <T>(promise: Promise<T>): Promise<T> =>
	new Promise((resolve, reject) => {
		const id = setTimeout(
			() => reject(new Error(`Timed out after ${CLAIM_TIMEOUT_MS}ms`)),
			CLAIM_TIMEOUT_MS,
		);
		promise.then(
			(value) => {
				clearTimeout(id);
				resolve(value);
			},
			(error) => {
				clearTimeout(id);
				reject(error);
			},
		);
	});

let currentTransport: SyncTransport | undefined;

// The most recent DAY this device claimed, so the end-of-sim publish can close
// its crash-recovery window. Module-level because a multi-day sim recurses
// through fresh play() closures; safe because only one day sim chain runs at a
// time (the gameSim lock). Intermediate days of a multi-day sim don't need
// completing - each newer-day claim supersedes them via the high-water mark.
// Single-game claims never touch it (see ownClaims).
let lastClaimedDay: number | undefined;
// ...and the games that claim covered, because completion is per gid: marking
// anything broader permanently fences games this sim never touched (see
// simDayClaimPolicy.ts).
let lastClaimedGids: number[] | undefined;

// Every slice this session claimed and has not yet closed, by gid. Single games
// can overlap: the gameSim lock is released before a game's upload finishes, so
// a quick second "Sim game" claims while the first is still publishing. With
// one shared slot, the first game's completion closed the SECOND game's claim -
// stamping that game simmed before its result had gone anywhere - and the
// second game's own result was then refused as stale on this very device and
// never published. Each sim now closes exactly the gids it claimed.
const ownClaims = new Map<number, number>();

// Gids whose slices THIS session closed. Their results are this device's own:
// the room cannot hold a different copy, because nobody can claim a gid after
// it is completed.
const ownCompleted = new Map<number, number>();

// SINGLE games whose results are durably queued but not yet confirmed in the
// room - their completion waits for the upload to land.
//
// A day sim in that state is left to its lease on purpose: completing a slice
// whose results might never arrive could fence the day forever. But the two
// cases are not alike. A single game's result cannot be discarded by the sync
// engine (it rebases like an edit - see isTimelineAdvanceLabel), so a queued
// one WILL publish, the only question being when: a phone that was put away a
// beat after "Sim my game" holds it until the app comes back. Leaving that to a
// 90-second lease meant the room's next scheduled sim treated the game as a
// crashed slice and played it again, and the phone's result then landed on top
// of that. So the completion is held here and fired by the drain that finally
// confirms the upload (completeDeferredSimDayFence, from onUploadComplete).
const deferred = new Map<number, number>();

// Why the most recent claim was refused, for the message the sim shows.
let lastRejection: string | undefined;
export const lastSimDayRejection = () => lastRejection;

const resetState = () => {
	lastClaimedDay = undefined;
	lastClaimedGids = undefined;
	ownClaims.clear();
	ownCompleted.clear();
	deferred.clear();
	lastRejection = undefined;
};

export const setupSimDayFence = (transport: SyncTransport) => {
	currentTransport = transport;
	resetState();
};

export const teardownSimDayFence = () => {
	currentTransport = undefined;
	resetState();
};

// Is everything this device has queued confirmed in the room? A single game's
// own drain can find nothing to send because an overlapping call's drain
// already swept its records into an entry that is still on its way up - so
// "my drain succeeded" is not "my result is in the room".
export const outboxIsEmpty = async (): Promise<boolean> => {
	const engine = getSyncEngine();
	if (!engine) {
		return true;
	}
	try {
		return (await engine.pendingUploadCount()) === 0;
	} catch {
		return false;
	}
};

const stageKey = () => `sim:${g.get("season")}`;

// On a league's server, which claims as it saves (claimForServer).
export type ServerFence = (ask: {
	stageKey: string;
	day: number;
	gids: number[];
	leaseMs: number;
}) => boolean;
let serverFence: ServerFence | undefined;
export const setServerFence = (fence: ServerFence | undefined) => {
	serverFence = fence;
};

// Claim the right to sim these games. Returns true when the sim may proceed:
// always outside a sync room, and for exactly one device per (season, day,
// games) inside one. A false return means another device already simmed (or is
// simming) some of these games - the caller must skip the day and catch up
// instead of simming, or its results would double-apply on the whole room.
export const claimSimDayFence = async (
	day: number,
	gids: number[],
	options?: { singleGame?: boolean },
): Promise<boolean> => {
	if (serverFence) {
		return serverFence({
			stageKey: stageKey(),
			day,
			gids,
			leaseMs: simDayLeaseMs(),
		});
	}
	const engine = getSyncEngine();
	const transport = currentTransport;
	if (!engine || !transport?.claimSimDay) {
		return true;
	}

	// TIMED: the claim is a cloud transaction, and an unbounded hang here is a
	// sim that freezes silently mid-click. A timeout counts as "not granted" -
	// the safe direction (skip and catch up; if the claim actually landed
	// server-side, its lease expires on its own).
	let granted = false;
	lastRejection = undefined;
	try {
		granted = await withClaimTimeout(
			transport.claimSimDay(
				stageKey(),
				day,
				gids,
				simDayLeaseMs(),
				syncRunId(),
			),
		);
	} catch (error) {
		syncDebugLog("simDayFence:claim-failed", { day, error: String(error) });
		return false;
	}
	if (granted) {
		for (const gid of gids) {
			ownClaims.set(gid, day);
			deferred.delete(gid);
			ownCompleted.delete(gid);
		}
		if (!options?.singleGame) {
			// The previous day of a multi-day sim is superseded by this one (see
			// lastClaimedDay); it is no longer a slice this session holds open.
			for (const gid of lastClaimedGids ?? []) {
				if (!gids.includes(gid)) {
					ownClaims.delete(gid);
				}
			}
			lastClaimedDay = day;
			lastClaimedGids = gids;
		}
	} else {
		lastRejection = transport.lastSimDayClaimRejection;
		syncDebugLog("simDayFence:rejected", { day, gids, reason: lastRejection });
		// The natural cause of a rejection is that this device is behind the
		// room's real history; pull it in rather than leaving stale state up.
		void engine.catchUp().catch(() => undefined);
	}
	return granted;
};

const complete = (day: number, gids: number[], how: string) => {
	for (const gid of gids) {
		ownClaims.delete(gid);
		deferred.delete(gid);
		ownCompleted.set(gid, day);
	}
	const transport = currentTransport;
	if (!transport?.completeSimDay) {
		return;
	}
	syncDebugLog("simDayFence:completed", { day, gids, how });
	void transport.completeSimDay(stageKey(), day, gids).catch(() => undefined);
};

// Close a claimed slice's crash-recovery window.
//
// `gids` names the slice: a single game passes its own gid, so overlapping
// single-game sims each close their own claim. Without it, the most recent day
// claim is closed.
//
// `synced` means the results are confirmed in the room: complete now. Not
// synced means they are durably queued but not yet confirmed. A whole day in
// that state is left to its lease - completing it could wedge the room on a
// crash (day fenced forever, results never published), and a day advance can
// still be discarded by the engine if it lost a race. A single game is
// different, for the reasons on `deferred`: it cannot be discarded, so its
// completion is only postponed, to the drain that lands it. Best-effort
// throughout: a failure just leaves the lease to expire.
export const completeClaimedSimDayFence = ({
	synced,
	singleGame,
	gids: sliceGids,
}: {
	synced: boolean;
	singleGame: boolean;
	gids?: number[];
}) => {
	let day: number | undefined;
	let gids: number[];
	if (sliceGids !== undefined) {
		gids = sliceGids.filter((gid) => ownClaims.has(gid));
		day = gids.length > 0 ? ownClaims.get(gids[0]!) : undefined;
		gids = gids.filter((gid) => ownClaims.get(gid) === day);
		if (
			lastClaimedGids !== undefined &&
			lastClaimedGids.length === sliceGids.length &&
			lastClaimedGids.every((gid) => sliceGids.includes(gid))
		) {
			lastClaimedDay = undefined;
			lastClaimedGids = undefined;
		}
	} else {
		day = lastClaimedDay;
		gids = lastClaimedGids ?? [];
		lastClaimedDay = undefined;
		lastClaimedGids = undefined;
	}
	if (day === undefined) {
		return;
	}
	if (synced) {
		complete(day, gids, "synced");
		return;
	}
	if (singleGame) {
		for (const gid of gids) {
			ownClaims.delete(gid);
			deferred.set(gid, day);
		}
		syncDebugLog("simDayFence:completion-deferred", { day, gids });
	} else {
		for (const gid of gids) {
			ownClaims.delete(gid);
		}
	}
};

// A full drain just confirmed everything that was queued - the deferred single
// games included. Idempotent; a completion for a day the fence has moved past
// is a no-op server-side.
export const completeDeferredSimDayFence = () => {
	if (deferred.size === 0) {
		return;
	}
	const byDay = new Map<number, number[]>();
	for (const [gid, day] of deferred) {
		byDay.set(day, [...(byDay.get(day) ?? []), gid]);
	}
	deferred.clear();
	for (const [day, gids] of byDay) {
		complete(day, gids, "deferred-upload-landed");
	}
};

// The games a queued single-game entry carries, read off the changeset itself
// so it needs no bookkeeping that a restart would lose: the game row a sim
// writes carries its gid and day.
export const fencedGamesIn = (
	entry: Pick<ChangesetEntry, "action" | "changeset">,
): { day: number; gids: number[] } | undefined => {
	if (!isSingleGameSimLabel(entry.action)) {
		return undefined;
	}
	const gids: number[] = [];
	let day: number | undefined;
	for (const change of entry.changeset.changes) {
		if (change.store !== "games" || change.type !== "put") {
			continue;
		}
		const value = change.value as {
			gid?: unknown;
			day?: unknown;
			fenceDay?: unknown;
		};
		if (typeof value?.gid !== "number") {
			continue;
		}
		// (College games are on their own calendar: the pro day their slice
		// was claimed on is kept beside it. One played without a claim of its
		// own isn't a slice.)
		const fenceDay = isCollegeGid(value.gid) ? value.fenceDay : value.day;
		if (typeof fenceDay === "number") {
			gids.push(value.gid);
			day ??= fenceDay;
		}
	}
	if (day === undefined || gids.length === 0) {
		return undefined;
	}
	return { day, gids };
};

export type QueuedResultVerdict = "publish" | "drop" | "wait";

// IS A RESULT THAT WAITED IN THE OUTBOX STILL THE ROOM'S TO RECEIVE?
//
// Asked by the sync engine before it publishes an entry that did not go up on
// its first attempt. Only a single game's result can be superseded this way: a
// device sims its own game, is put away before the upload lands, and while it
// is away the lease on its fence slice lapses and the room's scheduled sim
// plays the game as crash recovery. When the device comes back, its result is
// a second sim of a game the room already has, and publishing it would put
// two games' worth of aggregates on top of each other - the very thing the
// fence exists to prevent. So the fence is asked again, with the same pure
// policy the claim transaction uses:
//
//   - granted:              our slice is still ours (or recoverable) - publish.
//   - lease held elsewhere: someone is mid-sim on these games - wait.
//   - completed elsewhere, or the day is history - drop, and re-sync to what
//                           the room has.
//
// Never asked of a first attempt: the slice this session's sim claimed moments
// ago and is publishing right now (the policy would read our own live lease as
// "held" - and another device claiming a disjoint slice of the same day takes
// the holder field, so the own-claim check below can't cover it). Never of
// anything but a single-game entry either.
//
// EVERYTHING ELSE IS ASKED - including an entry this session never claimed.
// That used to be waved through: the only marker of "queued, not first
// attempt" was `deferred`, which is module state, so an app restart erased it
// and the queued result published blind on the next launch. That is exactly
// the phone put away mid-season and opened again in the playoffs: its stale
// regular-season game landed on top of a room that had long since played that
// day.
export const revalidateQueuedSingleGame = async (
	entry: Pick<ChangesetEntry, "action" | "changeset">,
): Promise<QueuedResultVerdict> => {
	const transport = currentTransport;
	if (!transport?.readSimDayClaim || !transport.claimSimDay) {
		return "publish";
	}
	const games = fencedGamesIn(entry);
	if (!games) {
		return "publish";
	}
	// This session's own result: a slice it claimed and has not closed (the
	// publish in flight right now), or one it closed itself.
	if (
		games.gids.every(
			(gid) =>
				ownClaims.get(gid) === games.day || ownCompleted.get(gid) === games.day,
		)
	) {
		return "publish";
	}

	let existing;
	try {
		existing = await withClaimTimeout(transport.readSimDayClaim());
	} catch (error) {
		syncDebugLog("simDayFence:revalidate-read-failed", {
			error: String(error),
		});
		// Cannot tell; the entry stays queued for the next kick.
		return "wait";
	}

	// Our own live claim, nobody else's since: the policy would call it held,
	// but it is held by us. Publish.
	if (
		existing &&
		existing.holderId === transport.clientId &&
		existing.stageKey === stageKey() &&
		existing.day === games.day &&
		games.gids.every((gid) => existing!.gids.includes(gid)) &&
		!games.gids.some((gid) => existing!.completedGids?.includes(gid))
	) {
		return "publish";
	}

	const decision = decideSimDayClaim(existing, {
		stageKey: stageKey(),
		day: games.day,
		gids: games.gids,
		now: Date.now(),
		leaseMs: simDayLeaseMs(),
		holderId: transport.clientId,
		holderRun: syncRunId(),
	});
	syncDebugLog("simDayFence:revalidate", {
		day: games.day,
		gids: games.gids,
		grant: decision.grant,
		reason: decision.grant ? undefined : decision.reason,
	});
	if (decision.grant) {
		// Take it back for real (the lease may have lapsed), so the room sees a
		// live holder again while the upload goes up.
		try {
			const granted = await withClaimTimeout(
				transport.claimSimDay(
					stageKey(),
					games.day,
					games.gids,
					simDayLeaseMs(),
					syncRunId(),
				),
			);
			return granted ? "publish" : "wait";
		} catch {
			return "wait";
		}
	}
	if (decision.reason === "lease-held") {
		return "wait";
	}
	// day-already-run or games-already-simmed: the room has these games from
	// someone else. This result is stale.
	for (const gid of games.gids) {
		deferred.delete(gid);
	}
	syncDebugLog("simDayFence:stale-result-dropped", {
		day: games.day,
		gids: games.gids,
		reason: decision.reason,
	});
	return "drop";
};
