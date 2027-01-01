// Records exactly which cache records changed, for cloud sync. This is the
// low-level primitive the sync layer drains to build changesets. It is
// deliberately dependency-free (it imports only fieldPaths.ts, mergeRows.ts and
// serialize.ts, which import nothing of the worker's) so it is safe to import
// from Cache.ts without any circular-dependency risk.
//
// It is DISABLED by default, so it has zero effect on normal play until the
// sync layer explicitly turns it on (e.g. once a league is loaded and we're in
// a synced session). While disabled, record() is a single boolean check.

import { applyPaths, type FieldPath } from "../core/sync/fieldPaths.ts";
import { mergeRows } from "../core/sync/mergeRows.ts";
import {
	deserializeChangeset,
	serializeChangeset,
} from "../core/sync/serialize.ts";

type ChangeType = "put" | "delete";

type PendingChange = {
	store: string;
	id: number | string;
	type: ChangeType;
	// For deletes only: a snapshot of the row as it existed at delete time. The
	// sync layer needs it to ship an IDENTITY-based delete for logically-keyed
	// stores (teamSeasons/teamStats), whose autoincrement `rid` diverges across
	// devices - deleting by raw `rid` on a receiver removes whatever local row
	// happens to hold that `rid`, wiping the wrong (often much older) season.
	// Undefined for puts (captureChangeset reads the live value) and for deletes
	// of rows that weren't in the cache.
	value?: any;
	// For puts: the record as it was before the FIRST write still waiting here
	// - what the change goes up against (sync/fieldPaths.ts). `base` when that
	// write was an ordinary edit's (its fields go up as paths), `simBase`
	// (JSON) when it was a sim's (a patch). Neither when it is unknown: the
	// record goes whole. Taken when the write is recorded, never when the
	// change is taken, because by then another window may have read the record
	// as the write left it - see recordBases.
	base?: unknown;
	simBase?: string;
	// The whole row before the first write still waiting here, whatever store
	// it is in: null for one that wasn't there, absent when unknown. What a
	// move, or what a sim played, is taken back to if the room had it
	// otherwise first (sync/v2/moves.ts). A sim's is JSON (`simWas`), unless
	// `simBase` already says it.
	was?: unknown;
	simWas?: string;
	// The same, being read from disk: a sim's of a store the cache doesn't hold
	// all of. Undefined: it couldn't be.
	wasOnDisk?: Promise<{ row: unknown } | undefined>;
	// A league mate's version gave this player or pick to somebody else, or
	// brought this very game, while the call that wrote it was running: it
	// can't stand.
	lost?: boolean;
	// Written by a sim.
	bySim?: boolean;
	// Part of a sim whose earlier part has been taken back.
	gone?: boolean;
};

// Store names are fixed lowercase identifiers with no colon, so a colon cleanly
// separates the store from the (possibly arbitrary) id with no collisions.
const key = (store: string, id: number | string) => `${store}:${id}`;

let enabled = false;

// Capture is OPT-IN, not opt-out: writes are recorded only while a
// cloud-tracked action (runCaptured) or a bulk sim window (beginSim/endSim) is
// in flight. The old model recorded by default and SUPPRESSED around
// non-tracked calls (view loads, heartbeats) - but a global suppress flag
// cannot attribute writes to callers: while any suppressed call was in flight
// (view loads run on every navigation, so nearly always), a concurrently
// executing action's writes were silently swallowed and never synced. Sims
// protected themselves with beginSim; trades/signings/phase changes had no
// protection at all. Inverting the model eliminates the whole class: an open
// capture window always records, calls that never open one (view loads,
// league import) simply never capture, and overlap resolves in favor of
// recording - over-capturing a record is harmless (whole-record idempotent
// writes), losing one forks the league.
let captureDepth = 0;
// SAVES THAT WERE STARTED AND ARE NOT WAITED FOR: the news of what a call did
// (util/logEvent.ts), which most of them just send off. Its date is looked up
// first, and a call that was over by then had closed its window: the news was
// on the device that made it, and never on another (a retired number, 12-28).
const unwaited = new Set<Promise<void>>();
// While > 0, writes are coming from applyChangeset (a remote change being
// applied locally). Those are expected to be uncaptured - the author already
// published them - so the invisible-write canary must not fire for them.
let applyDepth = 0;
// Canary: armed only while a shared-league sync session is CONNECTED (not for
// dev-mode logging). While armed, a write that lands outside any capture/sim/
// apply window is a write the rest of the room will never see - the device is
// silently forking (this is exactly how a view load once ran a whole private
// draft lottery). It is reported loudly but not blocked, since some local-only
// writes are legitimate (see the skip lists below).
let canaryArmed = false;
// Per-device-BY-DESIGN stores, mirrored from sync/changeset.ts (this module is
// deliberately dependency-free): trade/savedTrades/savedTradingBlock never
// sync. `messages` is here for its `read` flag, which each device tracks
// locally on purpose (rows are otherwise immutable).
const CANARY_SKIP_STORES = new Set([
	"trade",
	"savedTrades",
	"savedTradingBlock",
	"messages",
	// (Worked out from the players' stats by whichever device first asks.)
	"seasonLeaders",
]);
const CANARY_SKIP_GAME_ATTRIBUTES = new Set([
	"userTid",
	"userSid",
	"followSid",
	"collegeWatchOnly",
	"userSidHistory",
	"hideRatingsOnesDigitUserTeamToo",
	"tradeProposalsSeed",
	"teamFinancesPlan",
]);
// One report per store per session - the first hit identifies the code path,
// repeats would just spam.
const canaryReported = new Set<string>();

const canaryCheck = (store: string, id: number | string, type: ChangeType) => {
	if (
		!canaryArmed ||
		applyDepth > 0 ||
		CANARY_SKIP_STORES.has(store) ||
		(store === "gameAttributes" &&
			CANARY_SKIP_GAME_ATTRIBUTES.has(String(id))) ||
		canaryReported.has(store)
	) {
		return;
	}
	canaryReported.add(store);
	console.error(
		`[sync] INVISIBLE WRITE: ${type} to "${store}" (id ${String(
			id,
		)}) happened outside any capture window in a synced league. This write will NEVER reach the other devices - the code path that made it must run as a cloud-tracked action instead of (e.g.) a view load. This device may now be diverged.`,
		new Error("Written here").stack,
	);
};
// How many captures are on their way from here to the room's queue: drained, and
// in neither place yet (beginQueue).
let queueing = 0;
let queueWaiting: (() => Promise<void>) | undefined;
// How many sims are currently capturing. A sim runs fire-and-forget, so its
// writes interleave (across awaits) with any runSuppressed call that happens
// concurrently - a read-only view load, a cloud-only broadcast heartbeat, etc.
// Because `suppressed` is a GLOBAL flag that spans awaits, those interleaved sim
// writes would be silently dropped and never published: the sim advances locally
// but its delta never reaches the cloud, stranding every other device forever.
// While this is > 0, runSuppressed becomes a pass-through so nothing can swallow
// the sim's writes. Bracketed by game/play.ts around the sim.
let simDepth = 0;
// Calls under way that move the league on without a sim's window around them
// (the draft's picks), and when they or a sim last wrote something (midway).
let advanceCalls = 0;
let wroteAt = 0;
const MIDWAY_QUIET_MS = 2 * 60 * 1000;
// What each open sim window that advances the shared timeline publishes
// under ("playMenu.sim", "playMenu.day", ...), counted: whatever drains the
// tracker while one is open is draining (some of) that advance, and must be
// published as it - see afterAction.
const advances = new Map<string, number>();
const pending = new Map<string, PendingChange>();
// What was last taken from it (drain), in case it has to go back.
let drained: PendingChange[] = [];

// THE RECORD AS AN EDIT FIRST SAW IT (sync/fieldPaths.ts). An ordinary edit's
// changeset says which fields it changed, worked out against these, so a
// device applying it - or this device republishing it after a sim it waited
// out - sets those fields and leaves the rest (a sim's stats and injuries) as
// they are. Only for stores an edit shares with a sim, only inside an
// ordinary capture window (a sim's reads are noted apart, below), and copied
// at the first read, before the edit mutates the cached object in place.
// (A setting goes up whole all the same: changeset.ts.)
const BASE_STORES = new Set([
	"players",
	"teams",
	"teamSeasons",
	"draftPicks",
	"gameAttributes",
]);
// Written in place without being read in this window: what it was is unknown.
const NO_BASE = Symbol("noBase");
// (As JSON, like simBases below. Kept as copies they were so heavy that a
// window stopped at 5,000 of them, and with the college level on a trade had
// read more players than that before it got to the two teams' seasons: those
// went up whole, over the game a team had just played, and the trade said
// nothing of what it moved from, so two at once for one player both stood.)
const bases = new Map<string, string | typeof NO_BASE>();
// More records than a league keeps in memory, counted per window.
const MAX_NOTED = 40_000;
const takingBases = (store: string) =>
	enabled &&
	captureDepth > 0 &&
	simDepth === 0 &&
	applyDepth === 0 &&
	BASE_STORES.has(store);

// AND THE RECORD AS A SIM FIRST SAW IT, so the sim's writes to it go up as
// what changed (sync/fieldPaths.ts PatchSet): a day of games changes a
// player's stats row and a few fields, and a whole player is his whole
// career - nearly all of a sim day's bytes. Opened empty and
// emptied when the window closes. A record that goes up partway through (a
// drain inside the window), or that a league mate's version rewrites, loses
// its base for the rest of the window and goes whole: against the old base, a
// field changed and changed back would look unchanged, and the room would keep
// the in-between value.
//
// Kept as JSON, not as a copy: a sim day reads every player in the league
// (7,000+ with the college level on) and writes a fraction of them, and
// writing JSON is a third of the time of a copy and a fraction of the memory.
// Only the ones written are read back. Numbers JSON can't hold come back as
// strings, so a field holding one always counts as changed - never the other
// way round.
//
// And the few records that every game writes its own part of: a season's
// playoff series are one record, and its head-to-heads another, and a team's
// season is written by more than its own games. Two league mates each playing
// a game at the same moment both sent all of it, and the second one up took
// the first one's win off the bracket. These still go up whole
// (payloadParts.ts wireChange); what the sim changed is for laying a waiting
// one over what got in first (sync/v2/applyVersion.ts).
const SIM_BASE_STORES = new Set([
	"players",
	"teamSeasons",
	"teamStats",
	"playoffSeries",
	"headToHeads",
]);
const simBases = new Map<string, string | typeof NO_BASE>();
const takingSimBases = (store: string) =>
	enabled && simDepth > 0 && applyDepth === 0 && SIM_BASE_STORES.has(store);

// AND WHAT ELSE A SIM EDITS IN PLACE, only to be able to take the sim back
// (PendingChange.was): these go up as they always have.
const SIM_WAS_STORES = new Set(["teams", "draftPicks", "schedule", "allStars"]);
// The JSON of a record as the room was last sent it, or had it, in this
// window: of one with no base any more (dropSimBase), and of SIM_WAS_STORES.
const simWas = new Map<string, string>();
const takingSimWas = (store: string) =>
	enabled && simDepth > 0 && applyDepth === 0 && SIM_WAS_STORES.has(store);
// The games that came in while this window was open: one it goes on to play is
// the room's already.
const landedGames = new Set<number | string>();

// Note `value` (as read, or as it was before a put - NO_BASE when that's
// unknown) as the base of whichever window is open.
const noteBase = (
	store: string,
	id: number | string,
	value: unknown | typeof NO_BASE,
): void => {
	if (takingBases(store)) {
		const k = key(store, id);
		if (!bases.has(k) && bases.size < MAX_NOTED) {
			bases.set(k, value === NO_BASE ? NO_BASE : serializeChangeset(value));
		}
	} else if (takingSimBases(store)) {
		const k = key(store, id);
		if (!simBases.has(k) && simBases.size < MAX_NOTED) {
			simBases.set(k, value === NO_BASE ? NO_BASE : serializeChangeset(value));
		}
	} else if (takingSimWas(store) && value !== NO_BASE) {
		const k = key(store, id);
		if (!simWas.has(k) && simWas.size < MAX_NOTED) {
			simWas.set(k, serializeChangeset(value));
		}
	}
};

// WHAT A WAITING CHANGE GOES UP AGAINST, fixed when its write is recorded.
//
// The bases above are what each window first READ. They used to be looked up
// when the change was taken, which is not the same moment: a sim closes, and
// before its changes go up another window - an ordinary edit, the next sim -
// reads the record as the sim left it. That read was then the base, the record
// matched it, and the change went up saying nothing had changed. A synced
// league's draft lost pick 1-3 that way (2026-12-14): the pick row and its
// news reached every league mate, the drafted player's record never did, and
// he stayed in the draft pool everywhere but on the device that made the pick.
//
// A base noted before the write is the record before it (notePut notes the
// record being replaced, when nothing in this window read it first), so the
// base is taken here, as the write is recorded. A record already waiting keeps
// the base of its first write: what it goes up against is what the room last
// had. A base of the other kind than the window writing now (a sim's write on
// an edit's, or the reverse) travels whole: paths and patches are laid on the
// league mate's copy in different ways (sync/v2/applyVersion.ts).
const recordBases = (
	store: string,
	k: string,
	type: ChangeType,
	waiting: PendingChange | undefined,
): { base?: unknown; simBase?: string } => {
	if (type !== "put") {
		return {};
	}
	if (waiting !== undefined) {
		if (waiting.type !== "put") {
			return {};
		}
		if (takingBases(store)) {
			return waiting.base === undefined ? {} : { base: waiting.base };
		}
		if (takingSimBases(store)) {
			return waiting.simBase === undefined ? {} : { simBase: waiting.simBase };
		}
		// (Neither window takes bases of this store: as it was.)
		return waiting.base !== undefined
			? { base: waiting.base }
			: waiting.simBase !== undefined
				? { simBase: waiting.simBase }
				: {};
	}
	if (takingBases(store)) {
		const base = bases.get(k);
		return typeof base === "string" ? { base: deserializeChangeset(base) } : {};
	}
	if (takingSimBases(store)) {
		const simBase = simBases.get(k);
		return typeof simBase === "string" ? { simBase } : {};
	}
	return {};
};

// What the row was before the write being recorded now (PendingChange.was),
// not for a call that rewrites the league by the thousand. The same object put
// back was edited in place: only a base says what it was.
const MAX_WAS = 2000;
type Replaced = {
	prev: unknown;
	next: unknown;
	isNew?: boolean;
	onDisk?: () => Promise<unknown>;
};
type Was = Pick<
	PendingChange,
	"was" | "simWas" | "wasOnDisk" | "lost" | "bySim" | "gone"
>;
const recordWas = (
	store: string,
	id: number | string,
	k: string,
	type: ChangeType,
	waiting: PendingChange | undefined,
	deletedRow: unknown,
	replaced: Replaced | undefined,
): Was => {
	const out: Was = {};
	if (simDepth > 0 || waiting?.bySim) {
		out.bySim = true;
	}
	const landed = (simDepth > 0 ? landedUnderSim : landedUnderRead).get(k);
	if (landed?.moved) {
		out.lost = true;
	}
	if (store === "games" && type === "put" && landedGames.has(id)) {
		out.lost = true;
	}
	if (waiting !== undefined) {
		if (waiting.was !== undefined) {
			out.was = waiting.was;
		} else if (waiting.simWas !== undefined) {
			out.simWas = waiting.simWas;
		} else if (waiting.simBase !== undefined) {
			// (Kept apart from it: what is recorded now may not go up against it.)
			out.simWas = waiting.simBase;
		} else if (waiting.wasOnDisk !== undefined) {
			out.wasOnDisk = waiting.wasOnDisk;
		} else if (landed !== undefined) {
			out.was = landed.row;
		}
		if (waiting.lost) {
			out.lost = true;
		}
		if (waiting.gone) {
			out.gone = true;
		}
		return out;
	}
	if (landed !== undefined) {
		out.was = landed.row;
		return out;
	}
	if (simDepth > 0) {
		const noted = simBases.get(k);
		const json = typeof noted === "string" ? noted : simWas.get(k);
		if (json !== undefined) {
			out.simWas = json;
			return out;
		}
	} else if (captureDepth === 0 || pending.size >= MAX_WAS) {
		return out;
	}
	const read = bases.get(k);
	if (read !== undefined) {
		if (read !== NO_BASE) {
			out.was = deserializeChangeset(read);
		}
	} else if (type === "delete") {
		// (Nothing there to delete: a signing ends a negotiation whether or not
		// there was one.)
		out.was = deletedRow ?? null;
	} else if (replaced !== undefined && replaced.prev !== replaced.next) {
		if (
			simDepth > 0 &&
			replaced.prev === undefined &&
			!replaced.isNew &&
			replaced.onDisk
		) {
			// (Asked for before this write can be saved, so it is what was there.)
			out.wasOnDisk = replaced.onDisk().then(
				(row) => ({ row: row ?? null }),
				() => undefined,
			);
		} else {
			out.was = replaced.prev ?? null;
		}
	}
	return out;
};

// Players and picks: what a move moves. Whose one is, or undefined for a row
// that is gone.
const OWNED_STORES = new Set(["players", "draftPicks"]);
const ownerOf = (row: unknown) =>
	(row as { tid?: number } | null | undefined)?.tid;

// WHAT LANDED UNDER A CALL THAT HAD READ IT ALREADY (land below): the record as
// the room has it now, after the last version to touch it, which is what a
// write of this call's is taken back to. `moved`: the room gave the player or
// pick to somebody else meanwhile, so whatever the call goes on to write to him
// is of a league that is no more.
//
// An edit's reads and a sim's apart. A sim is started by a call, which reads
// the league on its way there, waits for what the room has that it lacks, and
// only then reads what it plays with: what that call had read before says
// nothing about the sim. And always the room's latest: a player released and
// signed again while a computer was offline used to be kept here as he was
// between the two, and the day it had simmed was taken back to that - a free
// agent on that device, and on a team in everybody else's league (12-28).
type LandedUnder = { row: unknown; moved: boolean };
const landedUnderRead = new Map<string, LandedUnder>();
const landedUnderSim = new Map<string, LandedUnder>();

const clearSimWindow = () => {
	simBases.clear();
	simWas.clear();
	landedGames.clear();
	landedUnderSim.clear();
};

export const changeTracker = {
	enable() {
		enabled = true;
	},

	disable() {
		enabled = false;
	},

	isEnabled() {
		return enabled;
	},

	// Forget everything pending without producing a changeset. Used after
	// league load/import, where the whole DB is the baseline and per-record
	// deltas are meaningless.
	reset() {
		pending.clear();
	},

	// Called from Cache on every add/put ("put") and delete ("delete"). Keyed by
	// store+id so only the latest intent per record is kept - a put-then-delete
	// collapses to a delete, matching whole-record last-write-wins semantics.
	// `replaced`: the row a put replaced, and the one it put there.
	record(
		store: string,
		id: number | string,
		type: ChangeType,
		value?: any,
		replaced?: Replaced,
	) {
		if (!enabled) {
			return;
		}
		if (captureDepth === 0 && simDepth === 0) {
			canaryCheck(store, id, type);
			return;
		}
		if (simDepth > 0 || advanceCalls > 0) {
			wroteAt = Date.now();
		}
		const k = key(store, id);
		const waiting = pending.get(k);
		const against = recordBases(store, k, type, waiting);
		pending.set(k, {
			store,
			id,
			type,
			value,
			...against,
			...recordWas(store, id, k, type, waiting, value, replaced),
		});
	},

	// For sync debug logs, so a capture wedge is diagnosable from the console.
	debugState() {
		return {
			enabled,
			captureDepth,
			simDepth,
			advances: [...advances.keys()],
			simBases: simBases.size,
		};
	},

	// Whether writes made right now would be recorded for sync (a cloud-tracked
	// action or sim window is open). Lets room-forking mutations (e.g. running
	// the draft lottery) refuse to execute from a context whose writes would
	// stay invisible to the rest of a synced room.
	isCapturing() {
		return captureDepth > 0 || simDepth > 0;
	},

	// Whether something that moves the league on is in the middle of it. (Not if
	// it hasn't written for minutes: whatever it is stuck on, the GM's changes
	// don't wait for it.)
	midway() {
		return (
			(simDepth > 0 || advanceCalls > 0) &&
			Date.now() - wroteAt < MIDWAY_QUIET_MS
		);
	},

	async runAdvance<T>(fn: () => Promise<T>): Promise<T> {
		advanceCalls += 1;
		wroteAt = Date.now();
		try {
			return await fn();
		} finally {
			advanceCalls -= 1;
		}
	},

	// Arm/disarm the invisible-write canary. Armed by the sync layer while a
	// shared-league session is connected; disarmed on teardown (the tracker
	// itself may stay enabled for dev logging, where uncaptured writes are
	// normal single-player behavior).
	setCanary(armed: boolean) {
		canaryArmed = armed;
		if (!armed) {
			canaryReported.clear();
		}
	},

	// What is drained from here is queued for the room by whoever drained it.
	// Until endQueue it is nowhere but in memory.
	beginQueue() {
		queueing += 1;
	},

	endQueue() {
		queueing = Math.max(0, queueing - 1);
		drained = [];
	},

	// Puts what waits here in line (queueSoFar in sync/afterActionHook.ts). It is
	// handed over by the sync layer, which the database can't import: that is a
	// circle, and the worker of a real build doesn't start with it.
	setQueueSoFar(queue: (() => Promise<void>) | undefined) {
		queueWaiting = queue;
	},

	async queueSoFar() {
		await queueWaiting?.();
	},

	// Whether a connected league has changes that aren't in line for its room yet
	// (Cache.savesWait).
	unqueued() {
		return canaryArmed && (pending.size > 0 || queueing > 0);
	},

	// Bracket applyChangeset's writes: they are uncaptured on purpose (the
	// author already published them), so the canary must ignore them.
	beginApply() {
		applyDepth += 1;
	},

	endApply() {
		applyDepth = Math.max(0, applyDepth - 1);
	},

	size() {
		return pending.size;
	},

	// Drop a specific record from the pending set. Used right after APPLYING a
	// remote change: we let the write record normally (so a concurrent local
	// action's writes to OTHER records are never lost), then immediately forget
	// just the record we applied so it isn't re-broadcast. This replaces the old
	// global "suppressed" flag for applies, which could silently swallow a
	// concurrent local sim's writes and leave it unpublished.
	forget(store: string, id: number | string) {
		pending.delete(key(store, id));
		changeTracker.dropSimBase(store, id);
	},

	// A LEAGUE MATE'S VERSION LANDED ON THIS RECORD (Cache.mirror). It is the
	// room's already, so it is never a change of ours - whatever window is open
	// here while it lands. It used to be recorded like any other write, and a
	// device that caught up while any captured call was running (the dashboard
	// loading its headlines) sent the whole version back to the room as its
	// own, whole records and all: the next device over did the same with that
	// one, and rows went round behind newer ones and landed on top of them. A
	// night's injuries went back a day that way (2026-12-23), and a third of
	// the versions a phone had to catch up on were copies of others.
	//
	// What does wait here is this device's own change to the record, if it has
	// one. It publishes after what landed, so it stays, laid over it - the same
	// rule as for the changes waiting in the outbox (resolveWrites in
	// sync/v2/applyVersion.ts). One with a base is laid over it field by field,
	// and what the room has now is its base from here on. One with none goes
	// whole: it stays as it is, with only the fields that landed set in it. A
	// delete stays deleted. A landed delete takes ours away, unless ours is an
	// edit's.
	//
	// `fields`: what landed was only these fields, and the record around them in
	// `value` is this device's own copy - with its own change already in it.
	//
	// Returns what the cache holds after: what landed, this device's own
	// (`value`), or nothing - and unless it is what landed, the database still
	// has to be told.
	land(
		store: string,
		id: number | string,
		landed: { type: ChangeType; value?: unknown; fields?: FieldPath[] },
		mine: unknown,
	): { type: "landed" } | { type: "ours"; value: unknown } | { type: "gone" } {
		const k = key(store, id);
		// What the room has now, given what it had.
		const inRoom = (had: unknown) =>
			landed.fields
				? applyPaths(had, landed.value, landed.fields)
				: landed.value;

		// The rest of a sim window goes up against that. (One with no base keeps
		// none.)
		let simRead: unknown;
		for (const noted of [simWas, simBases]) {
			const json = noted.get(k);
			if (typeof json === "string") {
				simRead = deserializeChangeset(json);
				if (landed.type === "put") {
					noted.set(k, serializeChangeset(inRoom(simRead)));
				} else if (noted === simBases) {
					simBases.set(k, NO_BASE);
				} else {
					simWas.delete(k);
				}
			}
		}
		const waiting = pending.get(k);
		// The game being played here has a result in the room: this one is not
		// the league's.
		if (store === "games" && landed.type === "put") {
			if (
				waiting?.bySim &&
				(waiting.was === null || waiting.wasOnDisk !== undefined)
			) {
				waiting.lost = true;
			} else if (simDepth > 0 && mine === undefined) {
				landedGames.add(id);
			}
		}
		// A move in the making here starts from what the room has now - unless
		// that is somebody else's.
		// (Its own copy: the cache holds what landed, and a call edits that in
		// place.)
		const nowInRoom = (had: unknown) =>
			landed.type === "delete"
				? null
				: had === null || !landed.fields
					? structuredClone(landed.value)
					: inRoom(had);
		const owned = OWNED_STORES.has(store);
		const noted = bases.get(k);
		if (typeof noted === "string") {
			const read = deserializeChangeset(noted);
			const under = landedUnderRead.get(k);
			const row = nowInRoom(under ? under.row : read);
			landedUnderRead.set(k, {
				row,
				moved: owned && ownerOf(read) !== ownerOf(row),
			});
		}
		if (simRead !== undefined && owned) {
			const row = nowInRoom(simRead);
			const under = landedUnderSim.get(k);
			if (under || ownerOf(simRead) !== ownerOf(row)) {
				landedUnderSim.set(k, { row, moved: true });
			}
		}
		const waitingJson = waiting?.simWas ?? waiting?.simBase;
		const was =
			waiting?.was !== undefined
				? waiting.was
				: waitingJson === undefined
					? undefined
					: deserializeChangeset(waitingJson);
		if (
			was === undefined &&
			waiting?.wasOnDisk !== undefined &&
			!landed.fields
		) {
			waiting.was = landed.type === "delete" ? null : landed.value;
			delete waiting.wasOnDisk;
		}
		if (waiting && was !== undefined) {
			waiting.was = nowInRoom(was);
			delete waiting.simWas;
			delete waiting.wasOnDisk;
			if (owned && ownerOf(was) !== ownerOf(waiting.was)) {
				waiting.lost = true;
			}
		}
		if (waiting === undefined) {
			return { type: "landed" };
		}
		if (waiting.type === "delete") {
			return landed.type === "delete" ? { type: "landed" } : { type: "gone" };
		}
		if (landed.type === "delete") {
			if (waiting.base === undefined || mine === undefined) {
				pending.delete(k);
				return { type: "landed" };
			}
			delete waiting.base;
			return { type: "ours", value: mine };
		}
		if (mine === undefined) {
			return { type: "landed" };
		}

		// (Where what it was before ours is known, what both did to it.)
		if (waiting.base !== undefined) {
			const had = waiting.base;
			const base = inRoom(had);
			waiting.base = landed.fields ? base : structuredClone(base);
			return { type: "ours", value: mergeRows(store, had, mine, base) };
		}
		if (waiting.simBase !== undefined) {
			const had = deserializeChangeset(waiting.simBase);
			const base = inRoom(had);
			waiting.simBase = serializeChangeset(base);
			return { type: "ours", value: mergeRows(store, had, mine, base) };
		}
		if (was && waiting.was) {
			return { type: "ours", value: mergeRows(store, was, mine, waiting.was) };
		}
		return { type: "ours", value: landed.fields ? inRoom(mine) : mine };
	},

	// Whether reads from this store are being noted right now (an ordinary
	// edit's window, or a sim's) - checked once before a bulk read loops over
	// its rows.
	takingBases(store: string) {
		// (Full, a window notes nothing more - noteBase - so its reads aren't
		// looked at row by row: a big action reads millions.)
		return (
			(takingBases(store) && bases.size < MAX_NOTED) ||
			(takingSimBases(store) && simBases.size < MAX_NOTED) ||
			(takingSimWas(store) && simWas.size < MAX_NOTED)
		);
	},

	// A cached record handed to a reader (Cache's reads).
	noteRead(store: string, id: number | string, value: unknown) {
		if (value === undefined) {
			return;
		}
		noteBase(store, id, value);
	},

	// A put about to replace the cached record `prev` with `next`. If the
	// record wasn't read in this window, `prev` is what it was - unless it is
	// the same object, edited in place from a reference held from before.
	notePut(store: string, id: number | string, prev: unknown, next: unknown) {
		if (prev === undefined && store === "gameAttributes") {
			// (Never set in this league yet. They are all in memory, so that is
			// known.)
			noteBase(store, id, { key: id });
			return;
		}
		noteBase(store, id, prev === undefined || prev === next ? NO_BASE : prev);
	},

	// The record went up (as `now`), or a league mate's version just landed on
	// it: no patch against an older copy for the rest of this sim window.
	dropSimBase(store: string, id: number | string, now?: unknown) {
		if (simDepth > 0) {
			const k = key(store, id);
			if (SIM_BASE_STORES.has(store)) {
				simBases.set(k, NO_BASE);
			}
			if (now === undefined) {
				simWas.delete(k);
			} else if (SIM_BASE_STORES.has(store) || SIM_WAS_STORES.has(store)) {
				simWas.set(k, serializeChangeset(now));
			}
		}
		// A change of ours still waiting on it: the copy its patch was to be
		// made against is no longer what the room has.
		const waiting = pending.get(key(store, id));
		if (waiting?.simBase !== undefined) {
			delete waiting.simBase;
		}
	},

	// What a waiting sim change goes up against, if known (recordBases).
	simBaseOf(change: PendingChange): unknown {
		return change.simBase === undefined
			? undefined
			: deserializeChangeset(change.simBase);
	},

	// What a sim had already sent of itself was taken back: what of it waits here
	// was simmed on top of that.
	simTakenBack() {
		for (const waiting of pending.values()) {
			if (waiting.bySim) {
				waiting.gone = true;
			}
		}
	},

	// What a waiting sim change is taken back to, if known (PendingChange.was).
	async wasOf(change: PendingChange): Promise<unknown> {
		if (change.was !== undefined) {
			return change.was;
		}
		if (change.simWas !== undefined) {
			return deserializeChangeset(change.simWas);
		}
		return (await change.wasOnDisk)?.row;
	},

	clearBases() {
		bases.clear();
		landedUnderRead.clear();
		landedUnderSim.clear();
	},

	// The sim that is open has what the room has, and reads what it plays with
	// from here on: what landed before was not under it.
	simReadsAfresh() {
		landedUnderSim.clear();
	},

	// Return all pending changes and clear the buffer.
	drain(): PendingChange[] {
		drained = [...pending.values()];
		pending.clear();
		return drained;
	},

	// Mark the start/end of a sim's capture window. While active, runSuppressed is
	// a pass-through, so a concurrent runSuppressed call (a read-only view load,
	// etc.) can't swallow the sim's interleaved writes. Counted, so nested/repeated
	// sims are safe; game/play.ts brackets each sim with these.
	//
	// `advance`: the label a sim that advances the shared timeline publishes
	// under - the same one passed to endSim (see advanceLabel).
	beginSim(advance?: string) {
		if (simDepth === 0) {
			clearSimWindow();
			wroteAt = Date.now();
		}
		simDepth += 1;
		if (advance !== undefined) {
			advances.set(advance, (advances.get(advance) ?? 0) + 1);
		}
	},

	endSim(advance?: string) {
		simDepth = Math.max(0, simDepth - 1);
		if (simDepth === 0) {
			clearSimWindow();
		}
		if (advance !== undefined) {
			const n = (advances.get(advance) ?? 0) - 1;
			if (n > 0) {
				advances.set(advance, n);
			} else {
				advances.delete(advance);
			}
		}
	},

	// The timeline advance being simmed right now, if one is: what anything
	// draining the tracker in the meantime publishes under.
	advanceLabel(): string | undefined {
		let last: string | undefined;
		for (const label of advances.keys()) {
			last = label;
		}
		return last;
	},

	// Put back what was drained last, as it couldn't be queued: it is taken again
	// later, with whatever was written to the same records since. (Nothing has
	// landed on it meanwhile: sync/editTurns.ts.)
	restore() {
		for (const change of drained) {
			const k = key(change.store, change.id);
			const since = pending.get(k);
			if (since === undefined) {
				pending.set(k, change);
				continue;
			}
			// What it was before is what it was before the first of the two.
			const { base, simBase, was, simWas, wasOnDisk } = change;
			const puts = change.type === "put" && since.type === "put";
			pending.set(k, {
				store: since.store,
				id: since.id,
				type: since.type,
				value: since.value,
				base: puts ? base : undefined,
				simBase: puts ? simBase : undefined,
				was,
				simWas: simWas ?? simBase,
				wasOnDisk,
				lost: change.lost || since.lost,
				bySim: change.bySim || since.bySim,
				gone: change.gone || since.gone,
			});
		}
		drained = [];
	},

	// Run fn as a cloud-tracked action: every write it makes (directly or through
	// code it awaits) is recorded while its window is open. Windows may overlap
	// freely (counted), and a concurrently-running non-captured call cannot
	// switch recording off.
	async runCaptured<T>(fn: () => Promise<T>): Promise<T> {
		captureDepth += 1;
		try {
			return await fn();
		} finally {
			await changeTracker.savesStarted();
			captureDepth = Math.max(0, captureDepth - 1);
		}
	},

	// A save that whoever started it may not wait for (unwaited, above).
	noteSave<T>(save: Promise<T>): Promise<T> {
		if (enabled && (captureDepth > 0 || simDepth > 0)) {
			const done: Promise<void> = save.then(
				() => {
					unwaited.delete(done);
				},
				() => {
					unwaited.delete(done);
				},
			);
			unwaited.add(done);
		}
		return save;
	},

	// Those there are, saved. Before a window closes.
	async savesStarted() {
		while (unwaited.size > 0) {
			await Promise.all(unwaited);
		}
	},

	// Run fn WITHOUT opening a capture window. Under the opt-in model this is
	// just fn() - a non-tracked call records nothing on its own - but writes are
	// still recorded if some OTHER capture/sim window is open at the time
	// (capture wins over suppression; see the header comment).
	async runSuppressed<T>(fn: () => Promise<T>): Promise<T> {
		return fn();
	},
};
