import { idb } from "../../../db/index.ts";
import { pickedByBoth } from "../../collegeLevel/schoolTaken.ts";
import { settingToG } from "../../league/loadGameAttributes.ts";
import type { FlushWatch } from "../../../db/Cache.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { checkApplyGuard } from "../applyGuard.ts";
import { syncDebugLog } from "../debugLog.ts";
import {
	applyRoomSnapshotPayload,
	validateRoomSnapshotPayload,
} from "../roomSnapshot.ts";
import { noteLanded } from "./noteLanded.ts";
import { onePerRecord } from "./onePerRecord.ts";
import {
	APPLIED_VERSION_KEY,
	REPLAY_THROUGH_KEY,
	decideApply,
	type ApplyDecision,
	type VersionedChangeset,
} from "./protocol.ts";
import {
	expandPatches,
	isDeviceLocal,
	preserveOwnMarks,
	sweepPhantomScheduleRows,
} from "../changeset.ts";
import { noteInjuryApply, recordInjuryForensics } from "../injuryForensics.ts";
import { upgradeLegacyChanges } from "../normalizeRecords.ts";
import {
	applyPatch,
	applyPaths,
	deepEqual,
	diffPaths,
	type FieldPath,
	PatchMismatchError,
	patchOf,
	type PatchSet,
	undoOf,
} from "../fieldPaths.ts";
import { mergeRows } from "../mergeRows.ts";
import { isTimelineAdvanceLabel } from "../actionLabels.ts";
import type { ChangesetEntry } from "../types.ts";
import {
	inRoomAfter,
	knowsBefore,
	recordKey,
	type RoomRows,
	roomRowsOf,
	rowBefore,
	turnedDownMoves,
	turnsOf,
	type TurnedDown,
} from "./moves.ts";

type Change = VersionedChangeset["changeset"]["changes"][number];
type PendingEntry = Omit<ChangesetEntry, "seq">;

// What landed of the settings, in g before anything else is done here: the
// next edit goes by g (a school picked is the list there and one more), and g
// used to be read again only when the screen was told, so an edit made just
// then took back what had landed. The season and the phase wait for that
// (refreshAfterApply): the cache is filled again for a new season first. And
// what other things are made from says there that it changed.
const WITH_THE_REST = new Set<unknown>([
	"nextPhase",
	"phase",
	"playerBioInfo",
	"schoolInfoCache",
	"season",
]);
const followSettings = async (changes: Change[]) => {
	for (const { store, id, type } of changes) {
		if (
			store === "gameAttributes" &&
			type === "put" &&
			!WITH_THE_REST.has(id)
		) {
			const row = await idb.cache.gameAttributes.get(id as string);
			if (row) {
				settingToG(row.key, row.value);
			}
		}
	}
};

// This device's own changes still waiting to publish, and a way to store one
// rewritten - so a version arriving underneath them can be layered under
// them (see resolveWrites). `takeBack` notes a move that can't stand any more
// (moves.ts) before the version it lost to is written, and `takenBack` is told
// once it is.
export type PendingRebase = {
	entries: PendingEntry[];
	save: (entry: PendingEntry) => Promise<void>;
	takeBack?: (entry: PendingEntry, version: number) => Promise<void>;
	takenBack?: (move: TurnedDown) => Promise<void>;
	// The school picked here was somebody else's first (schoolTaken.ts).
	schoolTaken?: (sid: number) => Promise<void>;
};

// Those changes by the record they are to, in the order they publish.
type OwnChanges = ReadonlyMap<
	string,
	{ entry: PendingEntry; change: Change }[]
>;
const ownChangesOf = (rebase: PendingRebase | undefined): OwnChanges => {
	const out = new Map<string, { entry: PendingEntry; change: Change }[]>();
	for (const entry of rebase?.entries ?? []) {
		for (const change of entry.changeset.changes) {
			const k = recordKey(change.store, change.id);
			const list = out.get(k) ?? [];
			list.push({ entry, change });
			out.set(k, list);
		}
	}
	return out;
};

// This device's copy of a record: the cache (the live truth, unflushed edits
// included), else the database (a store or row the cache doesn't hold).
const localRecord = async (store: string, id: number | string) => {
	const api = (idb.cache as any)[store];
	if (api) {
		const cached = await api.get(id);
		if (cached !== undefined) {
			return cached;
		}
	}
	try {
		return await (idb.league as any).get(store, id);
	} catch {
		return undefined;
	}
};

const hasOfferBoard = (...changes: Change[]) =>
	changes.some(
		(change) =>
			change.store === "teams" &&
			change.type === "put" &&
			(change.value as { offerBoard?: unknown } | undefined)?.offerBoard !==
				undefined,
	);

// WHAT ACTUALLY LANDS HERE, record by record (sync/fieldPaths.ts).
//
// - An ordinary edit carrying its fields sets those fields on this device's
//   copy and leaves the rest: a league mate's trade doesn't take back the
//   games a sim wrote to the same player. A timeline advance, or an edit with
//   no fields, lands whole, as it always has.
// - A record this device has its OWN change to, still waiting to publish,
//   keeps that change on top, as it publishes after what arrived. Where what it
//   was made from is known (moves.ts knowsBefore), what both did is put together
//   (mergeRows.ts). Else an edit's fields, or a sim's patch, are laid over it
//   (and the waiting copy becomes that); a whole record of ours takes the
//   arriving fields into it and stays, or stays as it is when what arrived is
//   whole too.
//   Either way this device shows what it is about to publish, and what it
//   publishes carries both. (A sim's patch used to be dropped here and the
//   record sent whole, as it was before what arrived: two league mates playing
//   a game each at once, and the second one up took the first one's stats and
//   injuries back.)
const resolveWrites = async (
	changes: Change[],
	advance: boolean,
	ours: OwnChanges,
	// The patches the changes came as, before they were made whole.
	theirPatches: ReadonlyMap<string, PatchSet[]>,
	// Of those, the ones that didn't line up with this device's copy.
	misfits: ReadonlySet<string>,
	// This device's copy of a record (see runRecord).
	local: (store: string, id: number | string) => Promise<unknown>,
): Promise<{
	writes: Change[];
	rewritten: Set<PendingEntry>;
	schoolTaken?: number;
}> => {
	const rewritten = new Set<PendingEntry>();
	let schoolTaken: number | undefined;
	const writes: Change[] = [];
	for (const change of changes) {
		const k = recordKey(change.store, change.id);
		const ownChanges = ours.get(k) ?? [];
		// What a move or a sim of ours has under it from here on (moves.ts).
		const madeFrom = (entry: PendingEntry, own: Change, row: unknown) => {
			if (entry.was && Object.hasOwn(entry.was, k)) {
				const patch =
					row && own.type === "put" ? patchOf(row, own.value) : undefined;
				if (patch) {
					entry.was[k] = undoOf(row, patch);
				} else {
					delete entry.was[k];
				}
				rewritten.add(entry);
			}
			if (entry.undo && Object.hasOwn(entry.undo, k)) {
				if (row && own.type === "put" && own.patch) {
					entry.undo[k] = undoOf(row, own.patch);
				} else {
					delete entry.undo[k];
					entry.before ??= {};
					entry.before[k] = structuredClone(row ?? null);
				}
				rewritten.add(entry);
			} else if (entry.before && Object.hasOwn(entry.before, k)) {
				entry.before[k] = structuredClone(row ?? null);
				rewritten.add(entry);
			}
		};
		const goWhole = (entry: PendingEntry, own: Change) => {
			if (own.type === "put" && (own.patch || own.paths)) {
				delete own.patch;
				delete own.paths;
				rewritten.add(entry);
			}
		};
		if (change.type === "delete") {
			// An edit of ours with fields stands over a delete (it publishes
			// after it, whole); otherwise as ever.
			let under: unknown;
			for (const { entry, change: own } of ownChanges) {
				if (own.type === "put" && own.patch) {
					goWhole(entry, own);
				}
				madeFrom(entry, own, under);
				under = own.type === "put" ? own.value : undefined;
			}
			if (
				!ownChanges.some(({ change: own }) => own.type === "put" && own.paths)
			) {
				writes.push(change);
			}
			continue;
		}

		const theirPaths = advance ? undefined : change.paths;
		const theirPatch = theirPatches.get(k);
		let next: any = change.value;
		if (theirPaths) {
			const mine = await local(String(change.store), change.id);
			if (mine !== undefined) {
				next = applyPaths(mine, change.value, theirPaths);
			}
		}

		let deleted = false;
		// Ours is a team's whole record with offers in it or in theirs: theirs
		// lands here, and offerBoardMerge.ts makes one of the two when ours goes
		// up, here and in the room.
		let boardsApart = false;
		for (const { entry, change: own } of ownChanges) {
			const under = deleted ? undefined : next;
			if (own.type === "delete") {
				madeFrom(entry, own, under);
				deleted = true;
				continue;
			}
			deleted = false;
			if (misfits.has(k) || (boardsApart && own.patch)) {
				// What it was made from isn't what the room will have: whole.
				goWhole(entry, own);
			}
			let merged: any;
			const base = knowsBefore(entry, k) ? rowBefore(entry, k, own) : undefined;
			if (
				base &&
				under &&
				!misfits.has(k) &&
				!boardsApart &&
				!hasOfferBoard(change, own)
			) {
				// What ours was made from is known: what we both did to it.
				if (change.id === "collegeUserSids") {
					schoolTaken ??= pickedByBoth(base, own.value, under);
				}
				merged = mergeRows(String(change.store), base, own.value, under);
				const kind = own.patch ? "patch" : own.paths ? "paths" : undefined;
				if (kind) {
					// (Made against what the room has now.)
					const made =
						kind === "patch"
							? patchOf(under, merged)
							: diffPaths(under, merged);
					delete own[kind];
					Object.assign(own, made && { [kind]: made });
				}
			} else if (own.paths) {
				merged = applyPaths(next, own.value, own.paths);
			} else if (own.patch) {
				try {
					merged = applyPatch(next, own.patch);
				} catch (error) {
					if (!(error instanceof PatchMismatchError)) {
						throw error;
					}
					goWhole(entry, own);
				}
			}
			// Ours whole: takes their fields into it.
			if (merged === undefined && theirPaths) {
				merged = applyPaths(own.value, change.value, theirPaths);
			} else if (merged === undefined && theirPatch) {
				merged = applyPatch(own.value, theirPatch, { loose: true });
			} else if (merged === undefined && hasOfferBoard(change, own)) {
				madeFrom(entry, own, under);
				boardsApart = true;
				continue;
			} else if (merged === undefined) {
				// Both whole: ours goes up after theirs and replaces it in the
				// room, so it is what stays here. (Theirs used to land here, and
				// the device that saved second had a different copy from
				// everybody else's, for good.)
				merged = structuredClone(own.value);
			}
			if (!deepEqual(merged, own.value)) {
				// (Its own copy: what lands goes in the cache, where it can be
				// edited in place before the waiting one is stored.)
				own.value = structuredClone(merged);
				rewritten.add(entry);
			}
			madeFrom(entry, own, under);
			next = merged;
		}

		if (deleted) {
			// Ours deletes it, publishing after this: it stays gone here.
			continue;
		}
		const { paths: _paths, ...rest } = change as Change & { paths?: unknown };
		writes.push({ ...rest, value: next } as Change);
	}
	return { writes, rewritten, schoolTaken };
};

// ---------------------------------------------------------------------------
// The v2 apply: where the version chain touches disk.
//
// The soundness core is ONE property, and everything else in v2 leans on it:
//
//   THE DATA AND THE MARKER COMMIT IN THE SAME INDEXEDDB TRANSACTION.
//
// Every wipe and fork in v1's history reduces to some marker (a watermark, a
// position stamp, a `seen` set) disagreeing with the data it described -
// because they were always written separately, so a kill between the two
// writes manufactured a liar. Here that state cannot be constructed: a killed
// apply rolls back BOTH, a completed apply commits BOTH, and on relaunch the
// marker read from the database is, by construction, the truth about the
// database.
// ---------------------------------------------------------------------------

// Read the applied version straight from the league DB - never from a cache
// or a mirror, because the DB row is the one thing that provably matches the
// DB's data.
export const readAppliedVersion = async (): Promise<number> => {
	const row = await (idb.league as any).get(
		"gameAttributes",
		APPLIED_VERSION_KEY,
	);
	return typeof row?.value === "number" ? row.value : 0;
};

// How far this device's walk back over the room's versions goes, if one is
// under way (see REPLAY_THROUGH_KEY).
export const readReplayThrough = async (): Promise<number | undefined> => {
	const row = await (idb.league as any).get(
		"gameAttributes",
		REPLAY_THROUGH_KEY,
	);
	return typeof row?.value === "number" ? row.value : undefined;
};

// Write the changes, and whatever `more` adds, in ONE transaction. Operations
// are issued synchronously so it stays active; it commits everything or -
// killed partway - nothing. Returns the flushes watched since before it opened
// (see patchCache).
const writeChanges = async (
	stores: string[],
	changes: Change[],
	more?: (transaction: any) => void,
): Promise<FlushWatch> => {
	const flushes = idb.cache.watchFlushes();
	try {
		const transaction = (idb.league as any).transaction(stores, "readwrite");
		for (const change of changes) {
			const objectStore = transaction.objectStore(String(change.store));
			if (change.type === "delete") {
				objectStore.delete(change.id);
			} else {
				objectStore.put(change.value);
			}
		}
		more?.(transaction);
		await transaction.done;
		return flushes;
	} catch (error) {
		idb.cache.unwatchFlushes(flushes);
		throw error;
	}
};

// Patch the in-memory cache to match records just committed to the DB. The
// cache is a mirror here, not a participant: if the process dies before this
// runs, the next launch fills the cache from the DB and sees the applied
// state. What lands is never captured as a change of this device's own, and
// what is already on disk isn't written to it again, unless a flush since
// `flushes` was opened (before the transaction that wrote them) put an older
// copy down after it. See Cache.mirror for both.
const patchCache = async (
	changes: (Change & { fields?: FieldPath[] })[],
	flushes: FlushWatch,
): Promise<void> => {
	await idb.cache.mirror(changes as any, flushes);
};

// A played game must never become scheduled again - the same rule the v1
// apply enforces (see applyChangeset). In the playoffs a sim rewrites the whole
// schedule from its own device's knowledge, so a schedule row for a game that
// has already been played can ride in a later version - and, applied, put that
// game back on the Daily Schedule as upcoming next to its own final score.
// Refused on this device only; read before the apply's transaction opens.
const withoutPlayedSchedule = async (
	changes: VersionedChangeset["changeset"]["changes"],
	version: number,
	// (Games saved by the run's versions before this one count as here.)
	run: VersionRun,
	// Records of ours that are being taken back: a game among them is not played.
	takenBack: ReadonlySet<string>,
): Promise<VersionedChangeset["changeset"]["changes"]> => {
	const gidOf = (change: (typeof changes)[number]) =>
		((change.value as { gid?: number } | undefined)?.gid ??
			change.id) as number;
	const playedNow = new Set(
		changes
			.filter((change) => change.store === "games" && change.type === "put")
			.map(gidOf),
	);
	const refused: number[] = [];
	const out: typeof changes = [];
	for (const change of changes) {
		if (change.store === "schedule" && change.type === "put") {
			const gid = gidOf(change);
			const staged = run.writes.get(recordKey("games", gid));
			if (
				playedNow.has(gid) ||
				staged?.type === "put" ||
				(staged === undefined &&
					!takenBack.has(recordKey("games", gid)) &&
					(await (idb.league as any).get("games", gid)) !== undefined)
			) {
				refused.push(gid);
				continue;
			}
		}
		out.push(change);
	}
	if (refused.length > 0) {
		syncDebugLog("v2:played-schedule-refused", { version, gids: refused });
	}
	return out;
};

// And any such row already on this device - landed before that rule, or in a
// checkpoint taken while one stood: removed here, uncaptured like the apply it
// cleans up after. The room's copy goes the next time whoever is in charge of
// simming rewrites the schedule without it; until then each device drops it.
export const dropPlayedScheduleRows = async (): Promise<number> => {
	changeTracker.beginApply();
	try {
		return await sweepPhantomScheduleRows();
	} finally {
		changeTracker.endApply();
	}
};

// See the v2:applied line below.
const SMALL_VERSION_RECORDS = 50;
export const storeCounts = (changes: readonly { store: unknown }[]) => {
	const counts = new Map<string, number>();
	for (const change of changes) {
		const store = String(change.store);
		counts.set(store, (counts.get(store) ?? 0) + 1);
	}
	return [...counts].map(([store, n]) => `${store}:${n}`).join(" ");
};

// ---------------------------------------------------------------------------
// A RUN: consecutive versions written in one transaction.
//
// A catch-up is a walk of dozens or hundreds of versions, and on a sim day
// every rostered player's record is in each one - written whole, his whole
// career, every version. Most of a league mate's catch-up was the database
// writing the same players over and over, a version at a time (the owner's
// capture 2026-12-09: 154 versions in 62 s, 56 s of it applying). The device
// that simmed those days wrote each player once per cache flush, not once a
// day. Now a league mate does the same: the versions that are already here
// are laid one after another in memory, each exactly as it was applied alone
// (each one's records read from the versions before it), and the run goes to
// disk as ONE transaction - each record once, at its last value, with the
// marker at the run's last version. The soundness core is unchanged: data and
// marker commit together, all of the run or none of it, and a run that never
// commits leaves the device at the version before it, to apply it again.
// ---------------------------------------------------------------------------

type StagedVersion = {
	vcs: VersionedChangeset;
	timing?: Record<string, number | undefined>;
	ms: number;
};

export type VersionRun = {
	// The version this run takes next (the applied marker + 1 at its start).
	next: number;
	// Every record's last write in the run, in the order of its last write.
	writes: Map<string, Change>;
	versions: StagedVersion[];
	// Records in, over all the run's versions.
	records: number;
	// Of the writes, those that are only some fields laid on this device's own
	// copy, and which: see changeTracker.land.
	fields: Map<string, FieldPath[]>;
	rebase?: PendingRebase;
	rewritten: Set<PendingEntry>;
	// Moves of ours that a version of the run got ahead of, and what their
	// records went back to.
	takenBack: TurnedDown[];
	restored: Change[];
	schoolTaken?: number;
	// Versions up to this one are a walk back over versions this device had
	// (REPLAY_THROUGH_KEY), laid loosely.
	replayThrough?: number;
	// Versions up to this one are laid as far as they fit (the engine's
	// mendMisfit).
	whatFitsThrough?: number;
	// Versions this device has the marker of, laid again for some of their
	// records (openAside): nothing is noted of them.
	aside?: boolean;
};

// A record as this device has it with the run's versions so far laid on it:
// the run's own write of it, else the cache, else the database.
const runRecord = async (
	run: VersionRun,
	store: string,
	id: number | string,
): Promise<unknown> => {
	const staged = run.writes.get(recordKey(store, id));
	if (staged) {
		return staged.type === "delete" ? undefined : staged.value;
	}
	return localRecord(store, id);
};

// The same, from the run and the cache only (what noteInjuryApply looks at).
const runCachedRecord = async (
	run: VersionRun,
	store: string,
	id: number | string,
): Promise<unknown> => {
	const staged = run.writes.get(recordKey(store, id));
	if (staged) {
		return staged.type === "delete" ? undefined : staged.value;
	}
	return (idb.cache as any)[store]?.get(id);
};

// A new run, starting at the version after this device's applied marker.
export const openRun = async (
	rebase?: PendingRebase,
	whatFitsThrough?: number,
): Promise<VersionRun> => ({
	next: (await readAppliedVersion()) + 1,
	writes: new Map(),
	versions: [],
	records: 0,
	fields: new Map(),
	rebase,
	rewritten: new Set(),
	takenBack: [],
	restored: [],
	replayThrough: await readReplayThrough(),
	whatFitsThrough,
});

// One of this device's own changes, found in the room: it doesn't wait any more,
// so the versions after it land over it like any other. (`left`: of one too big
// for one version, what still waits.)
export const landedInRoom = (
	run: VersionRun,
	entryId: string,
	left?: PendingEntry,
) => {
	if (run.rebase) {
		run.rebase = {
			...run.rebase,
			entries: run.rebase.entries.flatMap((entry) =>
				entry.id === entryId ? (left ? [left] : []) : [entry],
			),
		};
	}
	for (const entry of run.rewritten) {
		if (entry.id === entryId) {
			run.rewritten.delete(entry);
		}
	}
};

// Our waiting moves and sims that this version got ahead of (moves.ts), out of
// the queue as the run has it. Given back: what they had written.
const takeBackMoves = (
	run: VersionRun,
	vcs: VersionedChangeset,
	roomRows: RoomRows,
	advance: boolean,
) => {
	const taken = {
		out: [] as TurnedDown[],
		cut: new Set<PendingEntry>(),
		changes: [] as Change[],
		keys: new Set<string>(),
	};
	const { rebase } = run;
	if (!rebase || rebase.entries.length === 0) {
		return taken;
	}
	const room = new Map<string, Record<string, any> | null>();
	for (const change of vcs.changeset.changes) {
		const k = recordKey(change.store, change.id);
		const had = roomRows.get(k);
		if (had !== undefined) {
			room.set(
				k,
				inRoomAfter(had, change, {
					patch: change.type === "put" ? change.patch : undefined,
					advance,
				}),
			);
		}
	}
	const { out, cut } = turnedDownMoves(
		rebase.entries,
		room,
		turnsOf(vcs.changeset.changes, vcs.action),
	);
	taken.out = out;
	taken.cut = cut;
	if (out.length === 0) {
		return taken;
	}
	const gone = new Set(out.map(({ entry }) => entry));
	run.rebase = {
		...rebase,
		entries: rebase.entries.filter((entry) => !gone.has(entry)),
	};
	for (const entry of gone) {
		run.rewritten.delete(entry);
		for (const change of entry.changeset.changes) {
			taken.changes.push(change);
			taken.keys.add(recordKey(change.store, change.id));
		}
	}
	return taken;
};

// Lay one version on the run, exactly as applying it alone would land it
// (nothing is written yet: see commitRun). The admission rule is decideApply
// and nothing else; "gap" is returned to the caller (who recovers via the
// checkpoint), never worked around here. A version that throws partway adds
// nothing to the run - the versions before it can still be committed.
export const stageVersion = async (
	run: VersionRun,
	vcs: VersionedChangeset,
	// How the catch-up got it here (waiting on the read, the read, unpacking
	// it), carried onto the same log line.
	timing?: Record<string, number | undefined>,
): Promise<ApplyDecision["type"]> => {
	if (!checkApplyGuard()) {
		throw new Error(
			"Refusing to apply a v2 version: the loaded league is not the one this sync session belongs to.",
		);
	}

	// Timed so a log capture can tell a slow FETCH from a slow APPLY: the
	// field showed a 3-record signing arriving on the listener instantly and
	// then not painting for 30 seconds, and without this number that window
	// is invisible.
	const startedAt = Date.now();

	const applied = run.next - 1;
	const decision = decideApply(applied, vcs.version);
	if (decision.type !== "apply") {
		syncDebugLog("v2:apply-declined", {
			decision: decision.type,
			applied,
			incoming: vcs.version,
		});
		return decision.type;
	}

	// (A league's own server used to send some of them twice.)
	vcs.changeset.changes = onePerRecord(vcs.changeset.changes);

	const advance = isTimelineAdvanceLabel(vcs.action);
	// This device's copy - or, of a record a waiting move of ours wrote, what
	// the room has of it.
	const roomRows = roomRowsOf(run.rebase?.entries ?? []);
	const local = async (store: string, id: number | string) => {
		const k = recordKey(store, id);
		return roomRows.has(k)
			? (roomRows.get(k) ?? undefined)
			: runRecord(run, store, id);
	};

	// Records that came as patches, made whole from this device's copy - the
	// one the version was made from - before anything reads them.
	// In a walk back (see REPLAY_THROUGH_KEY) this copy can be newer than the
	// one the version was made from, so a patch that doesn't line up is laid
	// loosely: the versions after it set their own fields in turn.
	// And in a record this device has a change of its own to, waiting to
	// publish: its copy isn't the one the version was made from either.
	const walkingBack =
		run.replayThrough !== undefined && vcs.version <= run.replayThrough;
	const taken = takeBackMoves(run, vcs, roomRows, advance);
	const ours = ownChangesOf(run.rebase);
	const theirPatches = new Map<string, PatchSet[]>();
	const theirFields = new Map<string, FieldPath[]>();
	for (const change of vcs.changeset.changes) {
		const k = recordKey(change.store, change.id);
		if (change.type === "put" && change.patch) {
			theirPatches.set(k, change.patch);
			theirFields.set(
				k,
				change.patch.map(([path]) => path),
			);
		} else if (change.type === "put" && change.paths && !advance) {
			theirFields.set(k, change.paths);
		}
	}
	const misfits = new Set<string>();
	await expandPatches(vcs.changeset.changes, local, {
		loose: (change) =>
			walkingBack || ours.has(recordKey(change.store, change.id)),
		whatFits:
			run.whatFitsThrough !== undefined && vcs.version <= run.whatFitsThrough,
		onMisfit: (change) => {
			misfits.add(recordKey(change.store, change.id));
		},
	});
	if (misfits.size > 0 && !run.aside) {
		syncDebugLog("v2:replay-loose", {
			version: vcs.version,
			misfits: misfits.size,
			which: [...misfits].slice(0, 5).join(" "),
		});
	}

	// Same per-record protections the v1 apply gives (see applyChangeset):
	// never let a peer's device-local state (their controlled team, their
	// in-progress trades) overwrite ours, and never let a peer's player record
	// carry THEIR watch-list flag onto this device. Both resolved BEFORE the
	// transaction opens - an IndexedDB transaction dies if it idles across an
	// await.
	const kept = vcs.changeset.changes.filter(
		(change) => !isDeviceLocal(change.store, change.id),
	);
	// Players written by an older build, and its releasedPlayers rows (a store
	// that no longer exists, so the transaction below couldn't even open with
	// one), in the shape this build stores. See normalizeRecords.ts.
	const upgraded = await upgradeLegacyChanges(kept);
	const incoming = await withoutPlayedSchedule(
		upgraded,
		vcs.version,
		run,
		taken.keys,
	);
	// The records of a move taken back that this version doesn't write.
	const arriving = new Set(
		incoming.map((change) => recordKey(change.store, change.id)),
	);
	const restored: Change[] = [];
	for (const { store, id } of taken.changes) {
		const k = recordKey(store, id);
		// (Unknown on one queued by an older build: as it is.)
		if (!arriving.has(k) && roomRows.has(k)) {
			arriving.add(k);
			const row = roomRows.get(k);
			restored.push(
				row
					? { store, id, type: "put", value: structuredClone(row) }
					: { store, id, type: "delete" },
			);
		}
	}
	for (const change of incoming) {
		if (change.store === "players" && change.type === "put" && change.value) {
			await preserveOwnMarks(change.value, local);
			if (run.aside) {
				continue;
			}
			// Durable per-device record of any injury this remote row changes -
			// see injuryForensics.ts for the field incidents behind it.
			await noteInjuryApply(
				change.value,
				{
					action: vcs.action,
					version: vcs.version,
				},
				(store, id) => runCachedRecord(run, store, id),
			);
		}
	}

	// What lands, record by record: an edit's own fields, under this device's
	// own waiting changes (resolveWrites). Read before the transaction opens.
	let changes = incoming;
	let rewritten = new Set<PendingEntry>();
	let schoolTaken: number | undefined;
	changeTracker.beginApply();
	try {
		({
			writes: changes,
			rewritten,
			schoolTaken,
		} = await resolveWrites(
			[...incoming, ...restored],
			advance,
			ours,
			theirPatches,
			misfits,
			local,
		));
	} finally {
		changeTracker.endApply();
	}

	// Into the run: each record's write replaces any before it, and moves to
	// the end, so the transaction issues them in the order they last
	// happened.
	for (const change of changes) {
		const k = recordKey(change.store, change.id);
		// (Fields laid on a record that an earlier version of the run sent whole
		// aren't on this device's own copy.)
		// (Nor on what a move of ours was taken back to.)
		const fields = taken.keys.has(k) ? undefined : theirFields.get(k);
		if (fields === undefined) {
			run.fields.delete(k);
		} else if (!run.writes.has(k) || run.fields.has(k)) {
			run.fields.set(k, [...(run.fields.get(k) ?? []), ...fields]);
		}
		run.writes.delete(k);
		run.writes.set(k, change);
	}
	for (const entry of [...rewritten, ...taken.cut]) {
		run.rewritten.add(entry);
	}
	run.takenBack.push(...taken.out);
	run.restored.push(...restored);
	run.schoolTaken ??= schoolTaken;
	if (!run.aside) {
		run.versions.push({ vcs, timing, ms: Date.now() - startedAt });
	}
	run.records += vcs.changeset.changes.length;
	run.next = vcs.version + 1;
	return "apply";
};

// SOME RECORDS OF VERSIONS THIS DEVICE IS PAST, LAID AGAIN beside the league
// (sync/missedGames.ts): from the version it never had to the one it is on,
// each like any other, on its own copy of those records. Laid in order, every
// field ends as the last version that set it has it, whichever of them were
// here already. Nothing is written till the last of them is laid (commitAside).
// Give stageVersion only the records it is for.
export const openAside = (from: number): VersionRun => ({
	next: from,
	writes: new Map(),
	versions: [],
	records: 0,
	fields: new Map(),
	rewritten: new Set(),
	takenBack: [],
	restored: [],
	// (This copy is newer than the ones they were made from.)
	replayThrough: Infinity,
	aside: true,
});

// Write what they come to, where that isn't what is here already. The marker
// stays: call it between edits, with it at the last version laid. Gives what
// was written.
export const commitAside = async (run: VersionRun): Promise<Change[]> => {
	const changes: Change[] = [];
	for (const change of run.writes.values()) {
		const store = String(change.store);
		const here = await localRecord(store, change.id);
		if (change.type === "delete") {
			if (here !== undefined) {
				changes.push(change);
			}
			continue;
		}
		if (store === "players") {
			// (He may have been put on the watch list meanwhile.)
			await preserveOwnMarks(change.value, localRecord);
		}
		if (!deepEqual(here, change.value)) {
			changes.push(change);
		}
	}
	if (changes.length === 0) {
		return changes;
	}
	const stores = [...new Set(changes.map((change) => String(change.store)))];
	const flushes = await writeChanges(stores, changes);
	try {
		await patchCache(changes, flushes);
	} catch (error) {
		syncDebugLog("v2:cache-patch-failed", { aside: true, error });
	}
	await followSettings(changes);
	noteLanded({ action: "missedGames", changeset: { changes } });
	return changes;
};

// Write the run: every record's last write and the marker, in one
// transaction. A run with no versions writes nothing.
export const commitRun = async (run: VersionRun): Promise<void> => {
	if (run.versions.length === 0) {
		return;
	}
	if (!checkApplyGuard()) {
		throw new Error(
			"Refusing to apply a v2 version: the loaded league is not the one this sync session belongs to.",
		);
	}
	const startedAt = Date.now();
	const first = run.versions[0]!.vcs.version;
	const last = run.versions.at(-1)!.vcs.version;
	const changes = [...run.writes.values()];

	// Every store this run touches, plus gameAttributes for the marker.
	const stores = [
		...new Set([
			...changes.map((change) => String(change.store)),
			"gameAttributes",
		]),
	];

	// Our waiting changes, laid over what arrives: stored so they publish so.
	// And the moves it got ahead of, noted as over. Both before it is written,
	// so that an app closed right after has them as they go with it. (Laid over
	// it and it never written: it is applied again, over the same.)
	for (const entry of run.rewritten) {
		try {
			await run.rebase!.save(entry);
		} catch (error) {
			syncDebugLog("v2:pending-rebase-save-failed", {
				version: last,
				action: entry.action,
				error: String(error),
			});
		}
	}
	if (run.rewritten.size > 0) {
		syncDebugLog("v2:pending-rebased", {
			version: last,
			entries: run.rewritten.size,
		});
	}
	for (const { entry } of run.takenBack) {
		await run.rebase!.takeBack?.(entry, last);
	}

	// THE transaction: everything or nothing, marker included.
	// The walk back is over once the marker reaches where it went to.
	const walkDone = run.replayThrough !== undefined && last >= run.replayThrough;
	const flushes = await writeChanges(stores, changes, (transaction) => {
		const attributes = transaction.objectStore("gameAttributes");
		attributes.put({ key: APPLIED_VERSION_KEY, value: last });
		if (walkDone) {
			attributes.delete(REPLAY_THROUGH_KEY);
		}
	});
	if (walkDone) {
		run.replayThrough = undefined;
		syncDebugLog("v2:replay-through-done", { version: last });
	}

	// Disk is truth now; make memory agree. Failure here is cosmetic (a reload
	// refills from the DB), so it must never make the apply look failed.
	try {
		await patchCache(
			changes.map((change) => {
				const fields = run.fields.get(recordKey(change.store, change.id));
				return fields ? { ...change, fields } : change;
			}),
			flushes,
		);
	} catch (error) {
		syncDebugLog("v2:cache-patch-failed", { version: last, error });
	}

	await followSettings(changes);
	for (const { vcs } of run.versions) {
		noteLanded(vcs);
	}

	for (const move of run.takenBack) {
		await run.rebase!.takenBack?.(move);
	}
	if (run.schoolTaken !== undefined) {
		await run.rebase!.schoolTaken?.(run.schoolTaken);
	}

	const writeMs = Date.now() - startedAt;
	for (const { vcs, timing, ms } of run.versions) {
		syncDebugLog("v2:applied", {
			version: vcs.version,
			records: vcs.changeset.changes.length,
			action: vcs.action,
			// Which device sent it, and when: a capture that shows the same
			// records coming twice can say from where.
			by: String(vcs.authorId).slice(0, 6),
			sentAt: Number.isFinite(vcs.at)
				? new Date(vcs.at).toISOString().slice(5, 19)
				: undefined,
			// What a small version carried, store by store ("players:11
			// events:1"), so a capture can tell an edit from whatever else went
			// up under its name. A sim's hundreds of records say what they are
			// by their label.
			...(vcs.changeset.changes.length <= SMALL_VERSION_RECORDS
				? { stores: storeCounts(vcs.changeset.changes) }
				: {}),
			// Its own share (laying it on the run); the write is the run's, on
			// its last version.
			ms: vcs.version === last ? ms + writeMs : ms,
			...(run.versions.length > 1 && vcs.version === last
				? { run: `${first}-${last}`, written: changes.length, writeMs }
				: {}),
			...timing,
		});
	}
	// A small delta has no business taking seconds; when it does (Safari
	// IndexedDB stalling after idle is the known culprit), make the stall
	// visible in the capture instead of leaving a silent gap.
	if (writeMs > 5000) {
		syncDebugLog("v2:slow-apply", {
			version: last,
			...(run.versions.length > 1 ? { run: `${first}-${last}` } : {}),
			records: run.records,
			ms: writeMs,
		});
	}
};

// Apply one versioned changeset: a run of one.
export const applyVersionedChangeset = async (
	vcs: VersionedChangeset,
	timing?: Record<string, number | undefined>,
	// This device's own changes waiting to publish (see resolveWrites).
	rebase?: PendingRebase,
): Promise<ApplyDecision["type"]> => {
	if (!checkApplyGuard()) {
		throw new Error(
			"Refusing to apply a v2 version: the loaded league is not the one this sync session belongs to.",
		);
	}
	const run = await openRun(rebase);
	const outcome = await stageVersion(run, vcs, timing);
	if (outcome === "apply") {
		await commitRun(run);
	}
	return outcome;
};

// THIS DEVICE'S OWN WAITING CHANGES LAID ON A LEAGUE THAT DOESN'T HAVE THEM: a
// checkpoint just restored, or the league as the app finds it when an earlier
// start of it closed before saving them. Each lands here as it lands on everybody
// else (an edit's own fields, on the record as it is), under what this device
// has queued to the same records since.
//
// (They used to be written back whole. The record as it was when the change was
// made took every newer field of it back out, on this device only: a GM who
// reopened the game and placed a bet while a sim held his earlier budget change
// back lost the bet from his own league, and his next edit went up without it.)
export const layWaiting = async (
	entry: PendingEntry,
	since?: PendingRebase,
): Promise<void> => {
	// Queued before this device updated, they can be in the old shape too
	const changes = await upgradeLegacyChanges(entry.changeset.changes);
	const patches = new Map<string, PatchSet[]>();
	for (const change of changes) {
		if (change.type === "put" && change.patch) {
			patches.set(recordKey(change.store, change.id), change.patch);
		}
	}
	changeTracker.beginApply();
	let laid;
	try {
		laid = await resolveWrites(
			changes,
			false,
			ownChangesOf(since),
			patches,
			new Set(),
			localRecord,
		);
	} finally {
		changeTracker.endApply();
	}
	await reapplyOwnChangesLocally(laid.writes);
	for (const waiting of laid.rewritten) {
		await since!.save(waiting);
	}
};

// Put this device's OWN not-yet-published changes back after a checkpoint
// restore.
//
// A restore replaces the database wholesale with the room's truth - and a
// change still waiting in the outbox is, by definition, one the room does not
// have. Without this the device published its queued game as the next version
// and then did not have it: the restore had erased the game locally, the
// upload went up from the outbox copy, and a device never re-applies a version
// it authored. The person who simmed the game was the one person whose league
// showed it unplayed. No marker write: these records are not a version yet,
// and the marker stays what the checkpoint made it.
export const reapplyOwnChangesLocally = async (
	changesInput: VersionedChangeset["changeset"]["changes"],
): Promise<void> => {
	if (changesInput.length === 0) {
		return;
	}
	// Queued before this device updated, they can be in the old shape too
	const changes = await upgradeLegacyChanges(changesInput);
	const stores = [...new Set(changes.map((change) => String(change.store)))];
	const flushes = await writeChanges(stores, changes);
	try {
		await patchCache(changes, flushes);
	} catch (error) {
		syncDebugLog("v2:cache-patch-failed", { reapply: true, error });
	}
};

// Restore a full-state checkpoint that represents version `checkpointVersion`.
//
// The checkpoint replaces stores one atomic store-replacement at a time (the
// hardened v1 path, reused - validation, integrity gates, apply guard and
// all), so the marker CANNOT ride in those transactions. Instead it is
// written LAST, alone: until it lands, the marker still reads the old
// version, so a kill anywhere mid-checkpoint leaves a device that simply
// re-runs the whole checkpoint on retry. Re-running is idempotent - each
// store replacement produces the same bytes - so the retry converges, and the
// marker only ever advances over a database that fully IS the checkpoint.
export const applyCheckpointV2 = async (
	payload: unknown,
	checkpointVersion: number,
): Promise<void> => {
	const problems = validateRoomSnapshotPayload(payload as any);
	if (problems.length > 0) {
		throw new Error(
			`Refusing to restore the v2 checkpoint: ${problems.join("; ")}. Nothing on this device was changed.`,
		);
	}

	await applyRoomSnapshotPayload(payload as any);

	const transaction = (idb.league as any).transaction(
		"gameAttributes",
		"readwrite",
	);
	transaction.objectStore("gameAttributes").put({
		key: APPLIED_VERSION_KEY,
		value: checkpointVersion,
	});
	// A checkpoint is the room's whole league: no walk back left to finish.
	transaction.objectStore("gameAttributes").delete(REPLAY_THROUGH_KEY);
	await transaction.done;

	syncDebugLog("v2:checkpoint-applied", { version: checkpointVersion });
	// A restore replaces every player row wholesale, injuries included, so the
	// timeline needs the marker even though per-player diffs would be noise.
	void recordInjuryForensics({
		source: "checkpoint",
		detail: `restored to v=${checkpointVersion}`,
	});
};
