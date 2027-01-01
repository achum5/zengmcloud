import { roomNow } from "../../../common/roomClock.ts";
import {
	applyPatch,
	diffPaths,
	patchOf,
	PatchMismatchError,
	type FieldPath,
	type PatchSet,
	undoOf,
	valueAt,
} from "./fieldPaths.ts";
import type { LeagueUrlParts } from "../../../ui/router/types.ts";
import { idb } from "../../db/index.ts";
import { noteInjuryApply } from "./injuryForensics.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { isMove, recordKey } from "./v2/moves.ts";
import { normalizeAwardsRow } from "../../db/normalizeAwardsRow.ts";
import { storeInfos, type Store } from "../../db/Cache.ts";
import loadGameAttributes from "../league/loadGameAttributes.ts";
import {
	g,
	helpers,
	local,
	toUI,
	updatePhase,
	updatePlayMenu,
	updateStatus,
} from "../../util/index.ts";
import { getGlobalSettings } from "../../util/getGlobalSettings.ts";
import { initDefaults } from "../../util/loadNames.ts";
import { checkApplyGuard } from "./applyGuard.ts";
import { upgradeLegacyChanges } from "./normalizeRecords.ts";
import { syncDebugLog } from "./debugLog.ts";
import { writeIfFree } from "./editTurns.ts";
import { getSyncEngine } from "./engineHolder.ts";
import {
	holdsPhasePaint,
	isWatchingLiveBroadcast,
	noticeLiveResult,
} from "./liveWatchGate.ts";
import { PHASE } from "../../../common/constants.ts";
import { isOffDay } from "../../../common/specialGames.ts";
import { initUILocalGames } from "../../util/initUILocalGames.ts";
import { markLiveEvents } from "../../util/liveGameGate.ts";
import { recomputeLocalUITeamOvrs } from "../../util/recomputeLocalUITeamOvrs.ts";
import {
	describeRebuild,
	rebuildSeasonAggregates,
} from "./rebuildSeasonAggregates.ts";
import type {
	Phase,
	PlayoffSeries,
	UpdateEvents,
} from "../../../common/types.ts";
import { isCollegeGid } from "../../../common/college.ts";

// A college game's row in the games store (common/college.ts): the pro
// schedule and calendar don't follow it.
const isCollegeGameChange = (change: { id?: unknown }) =>
	isCollegeGid(Number(change.id));

// The landing page each phase redirects to, mirroring the redirect returned by
// each core/phase/newPhase* function (the ONLY phases those functions redirect
// for - the others intentionally have no redirect). A receiving device that
// applies a synced phase change navigates here, so followers "flip" to the new
// phase's page exactly like the simmer.
//   REGULAR_SEASON  -> newPhaseRegularSeason  -> season_preview
//   PLAYOFFS        -> newPhasePlayoffs       -> playoffs
//   DRAFT_LOTTERY   -> newPhaseBeforeDraft    -> history (awards)
//   DRAFT           -> newPhaseDraft          -> draft
//   RESIGN_PLAYERS  -> newPhaseResignPlayers  -> negotiation
//   FREE_AGENCY     -> newPhaseFreeAgency     -> free_agents
const PHASE_REDIRECT_URL: Partial<Record<Phase, LeagueUrlParts>> = {
	[PHASE.REGULAR_SEASON]: ["season_preview"],
	[PHASE.PLAYOFFS]: ["playoffs"],
	[PHASE.DRAFT_LOTTERY]: ["history"],
	[PHASE.DRAFT]: ["draft"],
	[PHASE.RESIGN_PLAYERS]: ["negotiation"],
	[PHASE.FREE_AGENCY]: ["free_agents"],
};

export const isPhaseLanding = (url: string) =>
	Object.values(PHASE_REDIRECT_URL).some((components) =>
		url.endsWith(`/${components.join("/")}`),
	);

// The league-URL components a receiving device should navigate to for a synced
// change INTO `phase`, or undefined to stay put. Mirrors finalize(): redirect
// only when the phase has a landing page AND this device's phaseChangeRedirects
// setting opts into it (so a user who turned redirects off is never yanked
// around, whether they're simming or following).
export const phaseRedirectComponents = (
	phase: Phase,
	phaseChangeRedirects: Phase[],
): LeagueUrlParts | undefined => {
	const components = PHASE_REDIRECT_URL[phase];
	if (!components || !phaseChangeRedirects.includes(phase)) {
		return undefined;
	}
	return components;
};

// A single changed cache record. Records are whole objects (a `put` replaces
// the entire record), which makes applying a changeset idempotent and safe to
// reorder across different records - the basis for last-write-wins sync.
export type SyncChange =
	| {
			store: Store;
			id: number | string;
			type: "put";
			value: any;
			// An ordinary edit's fields, when known (sync/fieldPaths.ts): a device
			// applying it sets these on its own copy and leaves the rest. Absent:
			// the whole record, as always.
			paths?: FieldPath[];
			// A sim's record, as what the sim changed in it (fieldPaths.ts
			// PatchSet): how it goes up (payloadParts.ts wireChange), with
			// `value` left out. A device applying it builds `value` from its
			// own copy first (expandPatches), so everything past that point sees
			// a whole record, as always.
			patch?: PatchSet[];
	  }
	// `value` is a snapshot of the deleted row, carried ONLY for logically-keyed
	// stores (teamSeasons/teamStats) so the receiver can delete the row matching
	// the logical identity (tid, season[, playoffs]) instead of blindly deleting
	// by `id` (the autoincrement `rid`, which points at a DIFFERENT row on a
	// device whose rids diverged). Absent for every other store's delete.
	| { store: Store; id: number | string; type: "delete"; value?: any };

// A batch of changes, ready to be JSON-serialized and shipped to the cloud.
export type Changeset = {
	changes: SyncChange[];
};

// What captureChangeset gives: with it, when players or picks changed hands or
// a sim wrote it, every record as it was before (v2/moves.ts; absent when one
// isn't known) - whole, or as what takes it back there - and which one, if any,
// a league mate's version had already given to somebody else or already played.
// This device's own, never sent.
export type CapturedChangeset = Changeset & {
	before?: Record<string, unknown>;
	undo?: Record<string, PatchSet[]>;
	lost?: string;
	// Of an edit that isn't either: the records in which it changed a list or
	// something in one, and what takes those fields back (mergeRows.ts).
	was?: Record<string, PatchSet[]>;
};

// Broad set of UI refresh signals - applying a remote changeset can touch
// almost anything, and the views only re-render for events they care about.
// "notes" is included because a synced change can be a game/player/team note
// edit; without it, a note that just synced in never repaints the box score,
// player page, etc. on the receiving device.
const APPLY_UPDATE_EVENTS: UpdateEvents = [
	"playerMovement",
	"gameAttributes",
	"team",
	"teamFinances",
	"playoffs",
	"gameSim",
	"notes",
];

const storeAPI = (store: Store) => (idb.cache as any)[store];

// A game played this season, if it has been. (Every pro one is in the cache;
// a college one is on disk once it's saved.)
const playedGame = (gid: number) =>
	isCollegeGid(gid) ? idb.merged.games.get(gid) : idb.cache.games.get(gid);

// Some stores' TRUE identity is a logical key, not their autoincrement primary
// key (`rid`). teamSeasons/teamStats rows are "the 2075 row for team 4" - but
// each device assigns its own `rid` to that row. When two devices independently
// create the same logical row (e.g. a season rollover that ran on more than one
// device, or a device that diverged and re-created it), syncing both by `rid`
// leaves the receiver holding TWO rows for one (tid, season). teamSeasons has a
// UNIQUE index on (tid, season) in IndexedDB, so the next flush throws "Index
// key is not unique" and ABORTS - taking every other pending write down with it,
// exactly the failure a Force resync hit.
//
// So before applying a put to one of these stores, we drop any existing row that
// shares the incoming row's logical identity but has a different `rid`. The
// logical row is then updated in place, converging on the author's `rid`, and no
// duplicate ever reaches the unique index. Replaying the whole log is
// deterministic (last write for a given identity wins), so all devices land on
// the same `rid`.
type IdentityRule = {
	// The primary key FIELD NAME, so apply can rewrite or strip it on a copy.
	pkField: string;
	// Resolve the LOCAL row that shares the incoming row's logical identity.
	// teamSeasons/teamStats use a unique IndexedDB index; draftPicks has no such
	// index, so it scans just its season-scoped slice.
	find: (api: any, value: any) => Promise<any | undefined>;
	// Disk-side identity lookup, for stores whose cache is season-scoped
	// (teamSeasons: past 3 seasons; teamStats: current season). A catch-up replay
	// can carry rows OLDER than the cache window; without checking disk, those
	// rows would look brand-new and could land next to (or on top of) their real
	// on-disk selves. Omit for fully-cached stores (draftPicks).
	findDisk?: (value: any) => Promise<any | undefined>;
	// The row's primary key, to delete/forget by (rid, or dpid for draftPicks).
	pk: (row: any) => number;
	sameIdentity: (a: any, b: any) => boolean;
};
const RECONCILE_BY_IDENTITY: Partial<Record<Store, IdentityRule>> = {
	teamSeasons: {
		pkField: "rid",
		find: (api, v) => api.indexGet("teamSeasonsByTidSeason", [v.tid, v.season]),
		findDisk: (v) =>
			(idb.league as any).getFromIndex("teamSeasons", "tid, season", [
				v.tid,
				v.season,
			]),
		pk: (row) => row.rid,
		sameIdentity: (a, b) => a.tid === b.tid && a.season === b.season,
	},
	teamStats: {
		pkField: "rid",
		find: (api, v) =>
			api.indexGet("teamStatsByPlayoffsTid", [v.playoffs, v.tid]),
		findDisk: async (v) => {
			const rows = await (idb.league as any).getAllFromIndex(
				"teamStats",
				"season, tid",
				[v.season, v.tid],
			);
			return rows.find((row: any) => row.playoffs === v.playoffs);
		},
		pk: (row) => row.rid,
		sameIdentity: (a, b) =>
			a.tid === b.tid && a.season === b.season && a.playoffs === b.playoffs,
	},
	// Draft picks carry an autoincrement `dpid` that DIVERGES across devices too
	// (a re-import re-numbers them). The lottery writes the current season's draft
	// ORDER onto each pick and syncs it by the author's `dpid`; on a re-imported
	// device that `dpid` addresses a DIFFERENT pick - often a FUTURE season's,
	// since those exist as placeholders - so the order lands on next year's pick,
	// making it look like the future lottery ran (and the current one is wrong).
	// Pick deletes as players are drafted hit the wrong pick the same way. The
	// pick's true identity is (season, round, originalTid); with no unique index
	// for it, scan just that season's slice via the cache's season index.
	draftPicks: {
		pkField: "dpid",
		find: async (api, v) => {
			const all = await api.indexGetAll("draftPicksBySeason", v.season);
			return all.find(
				(row: any) =>
					row.round === v.round && row.originalTid === v.originalTid,
			);
		},
		pk: (row) => row.dpid,
		sameIdentity: (a, b) =>
			a.season === b.season &&
			a.round === b.round &&
			a.originalTid === b.originalTid,
	},
};

// Stores whose rows have NO stable logical key but are immutable in practice at
// delete time, and whose autoincrement pk diverges across devices (renumbered by
// import). Deletes for these carry a snapshot of the deleted row; the receiver
// deletes the row whose CONTENT matches the snapshot, falling back to the raw id
// only when nothing matches. scheduledEvents: processed events are deleted as
// the sim advances - a delete by the author's `id` on a device whose ids shifted
// would remove a DIFFERENT pending event (and leave a phantom one to fire).
const DELETE_BY_CONTENT = new Set<Store>(["scheduledEvents", "events"]);

// Content-matched stores where a receiver with NO matching row must delete
// NOTHING, never fall back to the raw autoincrement id. An event id can name a
// different event on a device whose ids diverged, and a stale log line is
// recoverable while a wrong-row delete is not. (scheduledEvents keeps the
// fallback it always had: those rows are short-lived and pre-snapshot history
// still needs cleaning.)
const DELETE_BY_CONTENT_NO_FALLBACK = new Set<Store>(["events"]);

// Order-insensitive deep equality for plain JSON values (rows have been through
// JSON serialization, so only objects/arrays/primitives appear).
const deepEqual = (a: any, b: any): boolean => {
	if (a === b) {
		return true;
	}
	if (typeof a !== "object" || typeof b !== "object" || !a || !b) {
		return false;
	}
	if (Array.isArray(a) !== Array.isArray(b)) {
		return false;
	}
	const aKeys = Object.keys(a);
	const bKeys = Object.keys(b);
	if (aKeys.length !== bKeys.length) {
		return false;
	}
	return aKeys.every(
		(key) => Object.hasOwn(b, key) && deepEqual(a[key], b[key]),
	);
};

const rowMatchesSnapshot = (row: any, snapshot: any, pkField: string) => {
	const { [pkField]: _a, ...rowRest } = row;
	const { [pkField]: _b, ...snapshotRest } = snapshot;
	return deepEqual(rowRest, snapshotRest);
};

// Find the local row sharing the incoming row's logical identity, checking the
// cache first and falling back to disk for cache-scoped stores. Returns
// undefined when no local row has that identity.
const findByIdentity = async (rule: IdentityRule, store: Store, value: any) => {
	const existing = await rule.find(storeAPI(store), value);
	if (existing !== undefined && rule.sameIdentity(existing, value)) {
		return existing;
	}
	if (rule.findDisk && idb.league) {
		try {
			const diskRow = await rule.findDisk(value);
			if (diskRow !== undefined && rule.sameIdentity(diskRow, value)) {
				return diskRow;
			}
		} catch {
			// Index missing / read failed - treat as not found; the occupant check
			// below still prevents any clobbering.
		}
	}
	return undefined;
};

// Whatever row currently sits at `pk` locally - cache first, then disk, because
// the cache is season-scoped for some stores and an old-season row that only
// lives on disk would otherwise look like a free slot (writing there is exactly
// the historical-stats wipe this file guards against).
const getOccupant = async (store: Store, pk: number) => {
	const occupant = await storeAPI(store).get(pk);
	if (occupant !== undefined) {
		return occupant;
	}
	if (idb.league) {
		try {
			return await (idb.league as any).get(store, pk);
		} catch {
			// Store not in the league DB / read failed - treat as unoccupied; for
			// fully-cached stores the cache lookup above was already authoritative.
		}
	}
	return undefined;
};

// Apply a put to a logically-keyed store WITHOUT ever overwriting an unrelated
// row. The author addresses the row by ITS autoincrement pk, but on a device
// whose keys diverged (a league import renumbers them) that pk can point at a
// different logical row - blindly putting there overwrote it (the observed
// "teams lost a whole season of history" wipe: the author's current-season rids
// landed on top of this device's prior-season rows). Rules, in order:
//   1. A local row with the SAME identity at the author's pk - plain in-place put.
//   2. Local identity row elsewhere + author's pk slot FREE - converge: move our
//      row to the author's pk (deterministic replay lands all devices on the
//      author's numbering, and a free slot makes the move safe).
//   3. Local identity row elsewhere + author's pk OCCUPIED by an unrelated row -
//      update our row in place under its LOCAL pk; never touch the occupant.
//   4. No local identity row + author's pk free - put under the author's pk.
//   5. No local identity row + author's pk occupied by an unrelated row - insert
//      under a fresh local pk (autoincrement); never touch the occupant.
// Returns the pk the row was actually written under.
const applyIdentityPut = async (
	store: Store,
	rule: IdentityRule,
	value: any,
): Promise<number | string> => {
	const api = storeAPI(store);
	const authorPk = rule.pk(value);
	const existing = await findByIdentity(rule, store, value);

	let writtenPk: number | string;
	if (existing !== undefined && rule.pk(existing) === authorPk) {
		writtenPk = await api.put(value);
	} else {
		const occupant = await getOccupant(store, authorPk);
		const occupiedByOtherRow =
			occupant !== undefined && !rule.sameIdentity(occupant, value);

		if (existing !== undefined) {
			if (occupiedByOtherRow) {
				writtenPk = await api.put({
					...value,
					[rule.pkField]: rule.pk(existing),
				});
			} else {
				await api.delete(rule.pk(existing));
				changeTracker.forget(store, rule.pk(existing));
				writtenPk = await api.put(value);
			}
		} else if (occupiedByOtherRow) {
			const fresh = { ...value };
			delete fresh[rule.pkField];
			writtenPk = await api.add(fresh);
		} else {
			writtenPk = await api.put(value);
		}
	}

	// Sweep: exactly ONE local row may hold this logical identity. The unique
	// cache index can only surface one row per identity, so if a duplicate ever
	// sneaks in (a lookup that transiently missed, a partially-applied history),
	// the identity find above can't see it - but the store scan here can. A
	// lingering duplicate is poison: it violates the on-disk unique index
	// (aborting flushes) or resurfaces under a fresh high pk where season-range
	// consumers pick it up as the "latest" row.
	try {
		const all = await api.getAll();
		for (const row of all) {
			if (rule.pk(row) !== writtenPk && rule.sameIdentity(row, value)) {
				await api.delete(rule.pk(row));
				changeTracker.forget(store, rule.pk(row));
			}
		}
	} catch (error) {
		console.error(`Failed duplicate sweep for ${store}`, error);
	}

	return writtenPk;
};

// Replace an incoming player record's watch flag with this device's own, so
// watch lists stay per-user instead of bleeding across the room (a Cavs
// device's shortlist should only ever show on that device). The local value is
// looked up in the cache first, then on disk (retired players and prospects
// can be watched but may not be cached). If this device never watched the
// player, the incoming flag is dropped entirely. And the same for who this GM
// won't trade: a player who came in whole wasn't untouchable any more.
export const OWN_PLAYER_MARKS = ["watch", "untouchableTid"] as const;

// This device's copy of a record, where a caller has its own way to find it
// (the v2 apply: with the versions before it in the same run laid on).
export type LocalLookup = (
	store: string,
	id: number | string,
) => Promise<unknown>;

export const preserveOwnMarks = async (incoming: any, lookup?: LocalLookup) => {
	try {
		let localPlayer: any;
		if (lookup) {
			localPlayer = await lookup("players", incoming.pid);
		} else {
			localPlayer = await idb.cache.players.get(incoming.pid);
			if (localPlayer === undefined && idb.league) {
				localPlayer = await (idb.league as any).get("players", incoming.pid);
			}
		}
		for (const mark of OWN_PLAYER_MARKS) {
			if (localPlayer?.[mark] !== undefined) {
				incoming[mark] = localPlayer[mark];
			} else {
				delete incoming[mark];
			}
		}
	} catch {
		// If the lookup fails, err on the side of NOT importing someone else's
		// marks.
		for (const mark of OWN_PLAYER_MARKS) {
			delete incoming[mark];
		}
	}
};

// Which team THIS device is currently acting as. In the multiplayer model the
// league is in multi-team mode with all the friends' teams in `userTids` (which
// DOES sync - it's what makes re-signing, the draft, etc. treat every friend's
// team as human-controlled when the host sims). Only `userTid` - the one team
// you're currently viewing/managing - is per-device, so friends don't yank each
// other onto the same team.
export const DEVICE_LOCAL_GAME_ATTRIBUTES = new Set([
	"userTid",
	// The school this device's user coaches on the college level (the synced
	// list of coached schools is collegeUserSids).
	"userSid",
	// The school it follows when it coaches none (each friend their own).
	"followSid",
	// (And its Watch List only switch: its watch list is its own.)
	"collegeWatchOnly",
	// (And the schools it coached, season by season.)
	"userSidHistory",
	// Its own team put back on the tens digit for a screenshot: what this
	// device shows, nobody else's business.
	"hideRatingsOnesDigitUserTeamToo",
	// The seed behind "show me a fresh set of AI trade proposals" on the Trade
	// Proposals page - per-device UI state (each device browses proposals for its
	// own team). Sharing it would reshuffle every league-mate's proposals.
	"tradeProposalsSeed",
	// The Team Finances checkbox plan: which players you have ticked to ask
	// "what do the books look like without him". A private what-if, not a fact
	// about the league - and worse than merely visible, it is ONE record holding
	// a map of every team, so whole-record last-write-wins meant a league-mate
	// ticking a box on their own team replaced YOUR plan for YOUR team too.
	"teamFinancesPlan",
	// The v2 sync protocol's applied-version marker (see sync/v2/). It states
	// how far THIS device's database has applied the room's version chain, so
	// it must never travel to another device, and a checkpoint restore must
	// not clobber it (the v2 restore path writes it explicitly, last).
	"syncV2AppliedVersion",
	// How far a walk back over the room's versions goes (see
	// REPLAY_THROUGH_KEY): this device's own repair, like the marker.
	"syncV2ReplayThrough",
	// How far that room was gone through for games nobody played (missedGames.ts).
	"syncV2MissedLooked",
	// Which room the marker above belongs to. A version number is meaningful
	// only within ONE room's chain; without this, a copy of a league carried
	// its old room's marker into a NEW room and was believed - which let two
	// rooms sharing a league lineage cross-contaminate. On connect, a code
	// mismatch here resets the marker to 0 so the league joins the room
	// cleanly through its checkpoint.
	"syncV2Room",
]);

// Whole stores that are per-device scratch / personal UI state, never shared
// league data, so they must never be broadcast NOR applied from the log:
//   - trade:             the in-progress Trade page selection (staged pids/tid).
//                        Broadcasting it clobbers whatever trade a league-mate is
//                        assembling on their own device.
//   - savedTrades:       your personal saved/bookmarked trades.
//   - savedTradingBlock: your personal saved trading-block shopping list.
// Handled at the store level (not per-action) because even a legitimate action
// like proposeTrade touches these incidentally (it clears the staged trade and
// removes a saved trade) - so suppressing individual actions wouldn't be enough.
export const DEVICE_LOCAL_STORES = new Set<Store>([
	"trade",
	"savedTrades",
	"savedTradingBlock",
]);

export const isDeviceLocal = (store: Store, id: number | string) =>
	DEVICE_LOCAL_STORES.has(store) ||
	(store === "gameAttributes" && DEVICE_LOCAL_GAME_ATTRIBUTES.has(String(id)));

// Merge an incoming playoffSeries row with local knowledge instead of letting
// whole-row last-write-wins destroy it. The playoffs are the one place two
// devices legitimately write the SAME row concurrently: each game's sim
// updates its own series slot inside the season's single playoffSeries object,
// so a device that finishes a live game while behind on applies publishes its
// row built from STALE knowledge of everyone else's series - and, arriving
// later in the log, it clobbers them (a 4-0 sweep reverted to 3-0 in the
// field, which then scheduled a phantom "game 4").
//
// Series results are monotonic - a slot only ever GAINS games, and the sim-day
// fence guarantees two devices never sim the same game - so per-slot
// "most games played wins" is a true merge: it keeps each device's slots
// without inventing anything. Only attempted when the rows describe the same
// bracket state (season, round, matchups); anything else falls back to plain
// last-write-wins.
//
// The play-in is the same, one game a matchup, and its winners go into the
// first round as they are known (playoffBracket.ts placePlayInWinner): each
// row has only the ones its own device knew of, so a spot one of them has
// filled is filled.
type MergedMatchup = PlayoffSeries["series"][number][number];

const matchupGames = ({ home, away }: MergedMatchup) =>
	home.won + (away?.won ?? 0);

const sameTeams = (a: MergedMatchup, b: MergedMatchup) =>
	a.home?.tid === b.home?.tid && a.away?.tid === b.away?.tid;

const fillPlayInSpots = (
	matchup: MergedMatchup,
	other: MergedMatchup,
): MergedMatchup => {
	let filled = matchup;
	for (const side of ["home", "away"] as const) {
		const team = other[side];
		if (matchup[side]?.pendingPlayIn && team && !team.pendingPlayIn) {
			filled = { ...filled, [side]: team };
		}
	}
	return filled;
};

// One round (or one play-in tournament, whose last game is only there once the
// others are played: the longer one has it). Undefined: not the same one.
const mergeMatchups = <T extends MergedMatchup>(
	local: readonly T[],
	incoming: readonly T[],
	canGrow = false,
): T[] | undefined => {
	if (
		!Array.isArray(local) ||
		!Array.isArray(incoming) ||
		(!canGrow && local.length !== incoming.length)
	) {
		return undefined;
	}
	const merged: T[] = [];
	for (let i = 0; i < Math.max(local.length, incoming.length); i++) {
		if (!local[i] || !incoming[i]) {
			merged.push(incoming[i] ?? local[i]!);
			continue;
		}
		const mine = fillPlayInSpots(local[i]!, incoming[i]!) as T;
		const theirs = fillPlayInSpots(incoming[i]!, local[i]!) as T;
		if (!sameTeams(mine, theirs)) {
			return undefined;
		}
		merged.push(matchupGames(mine) > matchupGames(theirs) ? mine : theirs);
	}
	return merged;
};

export const mergePlayoffSeries = (
	local: PlayoffSeries | undefined,
	incoming: PlayoffSeries,
): { merged: PlayoffSeries; altered: boolean } => {
	const asIs = { merged: incoming, altered: false };
	if (
		!local ||
		local.season !== incoming.season ||
		local.currentRound !== incoming.currentRound ||
		!Array.isArray(local.series) ||
		!Array.isArray(incoming.series) ||
		local.series.length !== incoming.series.length ||
		(local.playIns?.length ?? 0) !== (incoming.playIns?.length ?? 0)
	) {
		return asIs;
	}

	let altered = false;
	const mergeAll = <T extends MergedMatchup[]>(
		mine: readonly T[],
		theirs: readonly T[],
		canGrow: boolean,
	): T[] | undefined => {
		const out: T[] = [];
		for (const [i, round] of theirs.entries()) {
			const merged = mergeMatchups(mine[i]!, round, canGrow);
			if (merged === undefined) {
				return undefined;
			}
			const same =
				merged.length === round.length &&
				merged.every((matchup, j) => matchup === round[j]);
			altered ||= !same;
			out.push(same ? round : (helpers.deepCopy(merged) as T));
		}
		return out;
	};

	const series = mergeAll(local.series, incoming.series, false);
	const playIns =
		local.playIns && incoming.playIns
			? mergeAll(local.playIns, incoming.playIns, true)
			: incoming.playIns;
	if (series === undefined || (incoming.playIns && playIns === undefined)) {
		return asIs;
	}
	return altered
		? {
				merged: { ...incoming, series, ...(playIns ? { playIns } : {}) },
				altered,
			}
		: asIs;
};

// Apply gameAttributes LAST, keeping relative order otherwise (records are
// whole-object last-write-wins, so reordering across different records is safe
// by design - see SyncChange). gameAttributes act as the changeset's COMMIT
// POINT: a season rollover writes `season` BEFORE it creates the new season's
// teamSeasons/players rows, so applying in capture order means an interrupted
// apply (a thrown record, a killed tab) can leave a receiver living in the new
// season with the new season's data missing - every mood/standings/roster
// computation then runs against a hole (this looked like "all my players'
// moods reset" in the field). Data first, then the attributes that make the
// app look at that data.
export const orderChangesForApply = (changes: SyncChange[]): SyncChange[] => {
	const data: SyncChange[] = [];
	const gameAttributes: SyncChange[] = [];
	for (const change of changes) {
		if (change.store === "gameAttributes") {
			gameAttributes.push(change);
		} else {
			data.push(change);
		}
	}
	return [...data, ...gameAttributes];
};

// Drain everything the tracker has recorded since the last capture and turn it
// into a self-contained changeset by reading the current value of each record.
// Whole-record values mean the receiver needs no prior state to apply this.
export const captureChangeset = async (): Promise<CapturedChangeset> => {
	const pending = changeTracker.drain();
	try {
		return await captureTaken(pending);
	} catch (error) {
		changeTracker.restore();
		throw error;
	}
};

// Whether a field an edit changed is a list, or an item of one, or of what is
// kept by somebody's number.
const inAList = (base: unknown, value: unknown, path: FieldPath) =>
	path.some((k) => typeof k === "number") ||
	[base, value].some((row) => {
		const field = valueAt(row, path);
		return typeof field === "object" && field !== null;
	});

const captureTaken = async (
	pending: ReturnType<typeof changeTracker.drain>,
): Promise<CapturedChangeset> => {
	const changes: SyncChange[] = [];
	// Of a sim's records that go up as a patch: the way back.
	const undo: Record<string, PatchSet[]> = {};
	const was: Record<string, PatchSet[]> = {};

	for (const waiting of pending) {
		const { store, id, type, value: deletedRow } = waiting;
		const typedStore = store as Store;

		// Never broadcast per-device/personal state (which team we control, the
		// in-progress/saved trade stores, etc. - see isDeviceLocal).
		if (isDeviceLocal(typedStore, id)) {
			continue;
		}

		if (type === "delete") {
			// An `events` row is keyed by an autoincrement `eid` that diverges across
			// devices (each generates its own), and events carry no stable logical
			// identity to reconcile by. So a delete-by-eid would remove a DIFFERENT,
			// unrelated event on every other device.
			//
			// With the deleted row's SNAPSHOT in hand there is a safe way through:
			// ship the content and let each receiver delete its own row matching it,
			// or nothing (DELETE_BY_CONTENT below, with no raw-id fallback for this
			// store). The trade revert relies on that to erase the trade's log entry
			// everywhere. Without a snapshot - a row that was never in this device's
			// cache - the delete stays LOCAL, the old behavior: the author's log is
			// cleaned and receivers keep a stale line rather than risk a real one.
			if (typedStore === "events" && deletedRow === undefined) {
				continue;
			}

			// For a logically-keyed store, carry the deleted row's identity so the
			// receiver deletes by (tid, season[, playoffs]) rather than by our `rid`
			// - which points at an unrelated row on a device whose rids diverged,
			// silently wiping the wrong (often much older) season. Content-matched
			// stores (scheduledEvents) carry the snapshot for the same reason.
			if (
				(RECONCILE_BY_IDENTITY[typedStore] ||
					DELETE_BY_CONTENT.has(typedStore)) &&
				deletedRow !== undefined
			) {
				changes.push({
					store: typedStore,
					id,
					type: "delete",
					value: deletedRow,
				});
			} else {
				changes.push({ store: typedStore, id, type: "delete" });
			}
			continue;
		}

		const value = await storeAPI(typedStore).get(id);
		if (value === undefined) {
			// Not in the in-memory cache. That does NOT mean it was deleted: the
			// cache is season-scoped, so a rollover's re-fill EVICTS rows that are
			// alive and well on disk. Shipping a blind delete here erased real
			// records (e.g. teamSeasons) from every other device in the room. Only
			// treat it as a delete if it's missing from disk too.
			let diskValue: any;
			try {
				diskValue = await (idb.league as any).get(typedStore, id);
			} catch {
				// Store not in the league DB / read failed - fall through to delete,
				// same as the old behavior.
			}
			if (diskValue !== undefined) {
				changes.push({ store: typedStore, id, type: "put", value: diskValue });
			} else {
				// Put then deleted before we captured - genuinely gone.
				changes.push({ store: typedStore, id, type: "delete" });
			}
		} else {
			// The fields this edit changed, against the record before its first
			// write (an ordinary edit's window only - see changeTracker's
			// recordBases).
			const base = waiting.base;
			let paths = base === undefined ? undefined : diffPaths(base, value);
			if (paths?.some((path) => inAList(base, value, path))) {
				was[recordKey(typedStore, id)] = undoOf(
					base,
					patchOf(base, value) ?? [],
				);
			}
			// (A setting is one thing.)
			if (typedStore === "gameAttributes") {
				paths = undefined;
			}
			// Or what a sim changed, against the record before the sim's first
			// write, to go up as a patch.
			const simBase =
				paths === undefined ? changeTracker.simBaseOf(waiting) : undefined;
			const patch = simBase === undefined ? undefined : patchOf(simBase, value);
			if (patch !== undefined) {
				undo[recordKey(typedStore, id)] = undoOf(simBase, patch);
			}
			changeTracker.dropSimBase(typedStore, id, value);
			changes.push(
				paths !== undefined
					? { store: typedStore, id, type: "put", value, paths }
					: patch !== undefined
						? { store: typedStore, id, type: "put", value, patch }
						: { store: typedStore, id, type: "put", value },
			);
		}
	}
	changeTracker.clearBases();

	const before: Record<string, unknown> = {};
	const unknown: string[] = [];
	let lost: string | undefined;
	const waitingByKey = new Map(
		pending.map((waiting) => [recordKey(waiting.store, waiting.id), waiting]),
	);
	const bySim = pending.some((waiting) => waiting.bySim);
	for (const change of changes) {
		const k = recordKey(change.store, change.id);
		const waiting = waitingByKey.get(k)!;
		if (!Object.hasOwn(undo, k) || waiting.lost) {
			const was = await changeTracker.wasOf(waiting);
			if (was === undefined) {
				unknown.push(k);
			} else {
				before[k] = was;
				delete undo[k];
			}
		}
		// (A sim only writes most players' stats, and those are his wherever he
		// plays: it can't stand on one it moved, or a game the room has.)
		if (
			waiting.gone ||
			(waiting.lost &&
				(!bySim || change.store === "games" || isMove([change], before)))
		) {
			lost ??= k;
		}
	}
	if (!bySim && !isMove(changes, before)) {
		return Object.keys(was).length > 0 ? { changes, was } : { changes };
	}
	if (unknown.length > 0) {
		syncDebugLog("v2:captured-without-before", {
			unknown: unknown.slice(0, 20),
			count: unknown.length,
		});
		return { changes };
	}
	return {
		changes,
		before,
		...(bySim ? { undo } : {}),
		...(lost === undefined ? {} : { lost }),
	};
};

// Apply a changeset received from another device. Writes go THROUGH the cache
// API (not raw IndexedDB) so the in-memory cache - the live source of truth -
// stays coherent; writing IndexedDB directly would be clobbered by the next
// Does this changeset play games of the CURRENT season while an earlier day
// of that season sits locally unplayed? See the call site for why that must
// never apply. Exported for tests.
export const guardDayContiguity = async (
	changeset: Changeset,
): Promise<void> => {
	let season: number;
	try {
		season = g.get("season");
	} catch {
		// No league loaded (bare test harness) - nothing to judge against.
		return;
	}

	// Only judge changesets that PLAY games of the season this device is in.
	// Cross-season applies (a replay walking old history) are judged at each
	// step against the season the device is in at that step.
	let minDay: number | undefined;
	const incomingGids = new Set<number>();
	for (const change of changeset.changes) {
		// A day with no game on it (the trade deadline, a date with no games -
		// season/offDays.ts) is lived by deleting its row: one this changeset
		// deletes has arrived with it.
		if (
			change.store === "schedule" &&
			change.type === "delete" &&
			typeof change.id === "number" &&
			// (College games are on their own calendar.)
			!isCollegeGid(change.id)
		) {
			incomingGids.add(change.id);
			continue;
		}
		if (change.store !== "games" || change.type !== "put") {
			continue;
		}
		const game = change.value as
			| { gid?: number; day?: number; season?: number }
			| undefined;
		if (
			game &&
			typeof game.gid === "number" &&
			// (College games are on their own calendar.)
			!isCollegeGid(game.gid) &&
			typeof game.day === "number" &&
			game.season === season
		) {
			incomingGids.add(game.gid);
			if (minDay === undefined || game.day < minDay) {
				minDay = game.day;
			}
		}
	}
	if (minDay === undefined) {
		return;
	}

	const scheduleRows = await idb.cache.schedule.getAll();
	const missingDays = new Set<number>();
	for (const row of scheduleRows) {
		if (typeof row.day !== "number" || row.day >= minDay) {
			continue;
		}
		// A row left for a date with no games (season/offDays.ts) has nothing
		// to arrive: the sim skips it.
		if (isOffDay(row.homeTid, row.awayTid)) {
			continue;
		}
		// Satisfied by this very changeset (a multi-day sim ships several days
		// at once).
		if (incomingGids.has(row.gid)) {
			continue;
		}
		// A leftover row for a game this device HAS is a phantom row - wrong,
		// but not missing data; the played-game sweep cleans those.
		if (await idb.cache.games.get(row.gid)) {
			continue;
		}
		missingDays.add(row.day);
	}
	if (missingDays.size === 0) {
		return;
	}

	const days = [...missingDays].sort((a, b) => a - b);
	getSyncEngine()?.markResyncNeeded();
	syncDebugLog("apply:refused-day-gap", {
		missingDays: days,
		incomingDay: minDay,
	});
	throw new Error(
		`Refusing to apply day ${minDay}: day ${days.join(", ")} of this season has not arrived on this device yet. Applying out of order would fork the league; it will self-repair from the room's checkpoint instead.`,
	);
};

// Visual refreshes held back while this device is inside a live playback (its
// own live sim, or following a league-mate's broadcast). The DATA always
// applies immediately - the chain never waits - but repainting the phase
// text, status line, score ticker, or navigating to a new phase's page
// mid-playback is a spoiler: "2027 Draft Lottery" in the header during game 6
// of the finals tells you exactly how the series ends. Flushed the moment the
// playback finishes.
let deferredRefresh:
	| {
			touchedSeason: boolean;
			touchedGameAttributes: boolean;
			touchedGames: boolean;
			touchedPhase: boolean;
			touchedStatus: boolean;
			touchedStores: Set<Store>;
			refreshUI: boolean;
			sweepGames: boolean;
			rebuildAggregates: boolean;
			redirect: boolean;
	  }
	| undefined;

export const isInLivePlayback = () =>
	local.liveSimGid !== undefined || isWatchingLiveBroadcast();

// The second reason to hold a refresh back, sharing the bank above: a
// multi-version catch-up walk. Every applied version repainted the entire UI -
// phase text, Play menu, status line, score ticker, a blanket realtimeUpdate,
// and a phase redirect - and the next version could not even be FETCHED until
// that finished, because the engine awaits it. Walking 150 versions therefore
// ran 150 full repaints to reach a state only the last one describes, and
// measurably dominated the join: the gaps between applies scaled with
// changeset size well past the recorded apply time.
//
// Only the paint waits. The correctness work above this hold - the
// season-scoped cache refill and the `g` reload - still runs per version,
// because the NEXT version applies against it.
let coalescingRefresh = false;

export const beginCoalescedRefresh = () => {
	coalescingRefresh = true;
};

export const endCoalescedRefresh = () => {
	coalescingRefresh = false;
	flushDeferredRefresh();
};

// Run whatever was banked, if nothing is still holding it back. Both holds
// share one bank, so whichever releases LAST is the one that paints - a
// catch-up walk finishing mid-broadcast must not paint, or it spoils exactly
// what the live hold exists to prevent.
//
// Checking the holds here is belt to refreshAfterApply's braces, not the
// barrier itself: it re-checks and re-banks, so a flush that slipped through
// would still not paint. What this check actually buys is skipping the
// correctness half it would re-run on the way to re-banking - a cache
// flush+fill is far too expensive to spend on a no-op.
const flushDeferredRefresh = () => {
	const pending = deferredRefresh;
	if (
		!pending ||
		isInLivePlayback() ||
		coalescingRefresh ||
		(pending.touchedPhase && holdsPhasePaint())
	) {
		return;
	}
	deferredRefresh = undefined;
	void refreshAfterApply(pending).catch((error) => {
		console.error("Deferred refresh failed", error);
	});
};

// Run any refresh that was held back during a live playback. Called wherever
// a playback ends (the live game page's game-over signal, a broadcast ending
// or expiring). Safe to call when nothing is pending.
export const flushDeferredRefreshAfterLive = () => {
	flushDeferredRefresh();
};

// The correctness half of a receiving device's refresh that comes after the
// data has landed: heal phantom/stranded schedule rows (v1) and rebuild the
// season's records and totals from the games. Run as soon as the data lands,
// even when the repaint is held for a live game (see refreshAfterApply).
const runApplyRepairs = async ({
	touchedGames,
	touchedStores,
	sweepGames,
	rebuildAggregates,
}: {
	touchedGames: boolean;
	touchedStores: Set<Store>;
	sweepGames: boolean;
	rebuildAggregates: boolean;
}) => {
	// A game/schedule change just landed: enforce the played-game invariant (no
	// schedule row may outlive its game) so any phantom left by an earlier
	// partial apply heals as soon as the next sync touches games. v1 only - a v2
	// apply is atomic, so it cannot manufacture phantoms or strand days.
	if (touchedGames && sweepGames) {
		try {
			await sweepPhantomScheduleRows();
		} catch (error) {
			console.error("Phantom schedule sweep failed", error);
		}

		// And the invariant the phantom sweep can't see: an unplayed row on a day
		// the league has already played past means a whole day's changeset never
		// reached this device. Only flag it here - recovery re-reads the entire
		// shared log, which is far too heavy to run from inside an apply. The
		// marker is durable, so the next connect does it.
		try {
			const stranded = await findStrandedScheduleRows();
			if (stranded.gids.length > 0) {
				console.error(
					`[sync] Missing day ${stranded.days.join(", ")} of the current season (league is on day ${stranded.maxPlayedDay}). Will re-read the shared log on the next connect.`,
				);
				getSyncEngine()?.markResyncNeeded();
			}
		} catch (error) {
			console.error("Stranded schedule check failed", error);
		}
	}

	// Records and team totals, replayed from the games. A season row lands here
	// WHOLE, and can be a game behind the games it arrived with - the author's
	// copy was stale when it simmed (see rebuildSeasonAggregates.ts) - while
	// the games themselves are append-only and complete. So after anything that
	// touched the games, or the rows summed from them, rebuild the current
	// season's records and totals from the games and publish whatever differed.
	if (
		rebuildAggregates &&
		(touchedGames ||
			touchedStores.has("teamSeasons") ||
			touchedStores.has("teamStats"))
	) {
		await repairAggregatesFromGames("apply");
	}
};

// What landed is shown before more is, or a burst of it would be a burst of
// half-drawn screens. But the league goes on without the screen: a page that
// takes longer than this to draw, or never does, held up every update after it
// (and everything tapped, which waits for those) till the app was reloaded.
const SCREEN_WAIT_MS = 5000;
const onScreen = (drawn: Promise<unknown>) => {
	const { promise, resolve } = Promise.withResolvers<void>();
	const timer = setTimeout(resolve, SCREEN_WAIT_MS);
	return Promise.race([drawn, promise]).finally(() => {
		clearTimeout(timer);
	});
};

// Everything a RECEIVING device must refresh after remote records landed, so
// it behaves like the device that ran the action: season-scoped cache refill,
// the in-memory `g` mirror, derived worker caches, phase text + Play menu +
// phase redirect, the status line, the score ticker, and the UI's
// realtimeUpdate. Shared by both sync engines - v1 calls it at the end of
// applyChangeset, v2 after each applied version and after a checkpoint
// restore. Every step is individually caught: one failing refresh must never
// skip the others (a throw in updatePhase once left headers frozen on the old
// phase).
export const refreshAfterApply = async ({
	touchedSeason,
	touchedGameAttributes,
	touchedGames,
	touchedPhase,
	touchedStatus,
	touchedStores,
	refreshUI,
	sweepGames,
	rebuildAggregates = true,
	redirect,
}: {
	touchedSeason: boolean;
	touchedGameAttributes: boolean;
	touchedGames: boolean;
	touchedPhase: boolean;
	touchedStatus: boolean;
	touchedStores: Set<Store>;
	refreshUI: boolean;
	// v1 only: heal phantom/stranded schedule rows left by per-record applies.
	sweepGames: boolean;
	// Whether this device's games can be trusted to be complete after this
	// apply, so records and totals may be rebuilt from them. A v1 apply that
	// dropped records passes false; the retry that lands them runs it.
	rebuildAggregates?: boolean;
	// Navigate to the new phase's landing page on a phase flip. Off for
	// checkpoint restores, where yanking the user to a phase page would be a
	// surprise rather than a continuation.
	redirect: boolean;
}): Promise<void> => {
	// A synced season rollover: persist what was just applied, then re-fill the
	// cache, exactly like finalize() does on the simmer for PRESEASON. The cache
	// scopes several stores to the current season (games, teamStats,
	// playoffSeries, allStars, headToHeads); without this a follower's cache
	// keeps last season's rows in "current season" queries forever.
	if (touchedSeason) {
		// If this fails, the cache keeps serving the OLD season's scoped rows while
		// g is about to say the new season - every view (moods, standings, rosters)
		// then computes against missing data until something else happens to
		// re-fill. Worth one immediate retry (the usual cause is a transient flush
		// collision); a second failure is loud because there is no silent recovery.
		// (The season as it now is: g still has the one before.)
		const refill = async () => {
			const season = await idb.cache.gameAttributes.get("season");
			await idb.cache.flush();
			await idb.cache.fill(season?.value as number | undefined);
		};
		try {
			await refill();
		} catch (error) {
			console.error("Failed to re-fill cache after synced rollover", error);
			try {
				await refill();
			} catch (error_) {
				console.error(
					"RETRY FAILED: cache is stale after a synced season rollover - the app may show wrong data until this league is closed and reopened",
					error_,
				);
			}
		}
	}

	// The cache store now holds the new gameAttributes rows, but the in-memory
	// `g` object (and the UI's copy) is stale until we reload it from the cache.
	if (touchedGameAttributes) {
		try {
			// (Not one every league has.)
			const bioInfo = () =>
				Object.hasOwn(g, "playerBioInfo") ? g.get("playerBioInfo") : undefined;
			const had = bioInfo();
			await loadGameAttributes();
			// Read in as names and countries (setGameAttributes.ts does the same).
			if (bioInfo() !== had) {
				local.playerBioInfo = undefined;
				await initDefaults({ force: true });
			}
		} catch (error) {
			console.error("Failed to reload gameAttributes after sync", error);
		}
	}

	// Invalidate worker-local derived caches exactly like the simmer does. The
	// simmer invalidates these inside its own sim/phase code, which a receiver
	// never runs - leaving stale means wrong leaders/mood/value math until this
	// device happens to sim.
	if (touchedGames || touchedStores.has("players")) {
		local.seasonLeaders = undefined;
		local.minFractionDiffs = undefined;
	}
	// (Daily progs end every player's year with the regular season.)
	if (touchedSeason || touchedPhase) {
		local.playerOvrMeanStdStale = true;
	}
	if (touchedSeason) {
		local.seasonLeaders = undefined;
		local.minFractionDiffs = undefined;
	}

	// Held back, STOP here: the data landed (cache refill and the g mirror above
	// are correctness, not paint), but every step below repaints the screen -
	// phase text, status, ticker, navigation, view refreshes. Mid-playback each
	// one can spoil the game still playing out; mid-catch-up each one is thrown
	// away by the next version a moment later. Bank the flags and run the rest
	// once the hold lifts. Merging keeps a burst of applies (the finals sim and
	// its phase change; a 150-version walk) down to a single flush - and the
	// phase redirect is then computed from the phase actually landed on, rather
	// than dragging the user through every intermediate one.
	// (And a phase change at the tip-off of a playoff game still being played
	// live in the room, watched here or not: "2027 Draft Lottery" in the header
	// is the title's final score.)
	const phaseHeld =
		(touchedPhase || !!deferredRefresh?.touchedPhase) && holdsPhasePaint();
	if (isInLivePlayback() || coalescingRefresh || phaseHeld) {
		// Held only for a league mate's playoff game still on (not this
		// device's own playback, nor a catch-up walk that runs it at the end):
		// a hold that can last a whole game, so the repairs - correctness, not
		// paint - go now, and only the repaint waits. (They run again at the
		// flush: idempotent, and the rebuild is throttled.)
		if (phaseHeld && !isInLivePlayback() && !coalescingRefresh) {
			await runApplyRepairs({
				touchedGames,
				touchedStores,
				sweepGames,
				rebuildAggregates,
			});
		}
		syncDebugLog("apply:refresh-deferred", {
			why: isInLivePlayback() ? "live" : phaseHeld ? "live-room" : "catchup",
			touchedPhase,
			touchedGames,
		});
		deferredRefresh = {
			touchedSeason: (deferredRefresh?.touchedSeason ?? false) || touchedSeason,
			touchedGameAttributes:
				(deferredRefresh?.touchedGameAttributes ?? false) ||
				touchedGameAttributes,
			touchedGames: (deferredRefresh?.touchedGames ?? false) || touchedGames,
			touchedPhase: (deferredRefresh?.touchedPhase ?? false) || touchedPhase,
			touchedStatus: (deferredRefresh?.touchedStatus ?? false) || touchedStatus,
			touchedStores: new Set([
				...(deferredRefresh?.touchedStores ?? []),
				...touchedStores,
			]),
			refreshUI: (deferredRefresh?.refreshUI ?? false) || refreshUI,
			sweepGames: (deferredRefresh?.sweepGames ?? false) || sweepGames,
			rebuildAggregates:
				(deferredRefresh?.rebuildAggregates ?? true) && rebuildAggregates,
			redirect: (deferredRefresh?.redirect ?? false) || redirect,
		};
		return;
	}

	// A phase change is more than a data change: the phase text, the Play menu
	// options, and phase-routed views all need refreshing - and the device should
	// navigate to the new phase's page. finalize() does all of this for the device
	// that ran the phase change; a receiving device must do the SAME, or it writes
	// the new phase to data but keeps showing the old phase's page (e.g. stuck on
	// Draft Lottery after the simmer advanced to the Draft).
	const updateEvents: UpdateEvents = [...APPLY_UPDATE_EVENTS];
	// Store-keyed refresh events the blanket set doesn't cover, so followers on
	// those views live-update like the author's device.
	if (touchedStores.has("draftLotteryResults")) {
		updateEvents.push("draftLottery");
	}
	if (touchedStores.has("teams")) {
		updateEvents.push("retiredJerseys");
	}
	if (touchedStores.has("allStars")) {
		updateEvents.push("allStarDunk", "allStarThree");
	}
	if (touchedStores.has("scheduledEvents")) {
		updateEvents.push("scheduledEvents");
	}
	let redirectUrl: string | undefined;
	if (touchedPhase) {
		updateEvents.push("newPhase");

		try {
			await updatePhase();
		} catch (error) {
			console.error("Failed to refresh phase text after sync", error);
		}

		// Reset the same worker-local flags the simmer's phase functions reset, so
		// a follower's later behavior (live-sim stop points, fantasy draft results
		// panel) doesn't run on state from a previous season's phases.
		try {
			const phase = g.get("phase") as Phase;
			if (phase === PHASE.PLAYOFFS) {
				local.playingUntilEndOfRound = false;
			}
			if (phase === PHASE.FANTASY_DRAFT || phase === PHASE.EXPANSION_DRAFT) {
				local.fantasyDraftResults = [];
			}
		} catch (error) {
			console.error("Failed to reset local phase flags after sync", error);
		}

		// Redirect to the new phase's landing page, honoring the user's
		// phaseChangeRedirects setting (same gate finalize uses). This is what makes
		// a follower actually "flip" to the new phase instead of sitting on the
		// previous phase's page.
		if (redirect) {
			try {
				const phase = g.get("phase") as Phase;
				const globalSettings = await getGlobalSettings();
				const components = phaseRedirectComponents(
					phase,
					globalSettings.phaseChangeRedirects,
				);
				if (components) {
					redirectUrl = helpers.leagueUrl(components);
				}
			} catch (error) {
				console.error("Failed to compute phase redirect after sync", error);
			}
		}
	}

	// Refresh the status line ("X days left in free agency", draft progress) on a
	// receiving device. A phase change also moves the status (e.g. into/out of
	// free agency), so recompute in either case - and a league mate's draft
	// pick, which is what turns it to "Draft in progress...". updateStatus()
	// with no argument derives the right text from the just-updated g. (Paused or
	// not is a game attribute.)
	const touchedDraft =
		(touchedStores.has("players") || touchedGameAttributes) &&
		(g.get("phase") === PHASE.DRAFT || g.get("phase") === PHASE.FANTASY_DRAFT);
	if (touchedStatus || touchedPhase || touchedDraft) {
		try {
			await updateStatus();
		} catch (error) {
			console.error("Failed to refresh status after sync", error);
		}
	}

	await runApplyRepairs({
		touchedGames,
		touchedStores,
		sweepGames,
		rebuildAggregates,
	});

	// Today's date (the header's date tile, the scores bar's today) and the
	// Play menu. The simmer refreshes both at the start of every day it sims
	// (cbRunDay); a receiving device only ever did on a phase change, so a
	// league mate's day sim - the auto-play scheduler's, above all - left
	// this device's header on the night already played, and the Play menu
	// offering "Until trade deadline" after it passed. Every apply, then: it
	// reads only the cache, and after the repairs above, which can drop
	// schedule rows that today is read from.
	try {
		await updatePlayMenu();
	} catch (error) {
		console.error("Failed to refresh play menu after sync", error);
	}

	// The LeagueTopBar score ticker is fed by a separate UI-state channel, not by
	// the cache/realtimeUpdate path. When a synced sim adds games, rebuild it from
	// the (now-updated) cache so the ticker reflects the new results - its
	// slate of next games read fresh, as the simmer's is at the end of a sim:
	// the memo would still be quoting the night that was just played.
	if (touchedGames) {
		try {
			await initUILocalGames({ freshTicker: true });
		} catch (error) {
			console.error("Failed to refresh LeagueTopBar after sync", error);
		}
	} else if (touchedStores.has("players") || touchedStores.has("teams")) {
		// No new results, but a roster changed - a league mate reset their
		// starting five, an injury was healed, a team's injury setting moved -
		// and the next game's spread reads all of that. Without this the bar
		// kept quoting the old number while the schedule quoted the new one.
		try {
			await recomputeLocalUITeamOvrs();
		} catch (error) {
			console.error("Failed to refresh LeagueTopBar spread after sync", error);
		}
	}

	if (refreshUI) {
		try {
			// Passing the URL makes the UI navigate (like finalize's redirect);
			// without it, realtimeUpdate just refreshes the current page in place.
			await onScreen(
				redirectUrl !== undefined
					? toUI("followPhase", [updateEvents, redirectUrl])
					: toUI("realtimeUpdate", [updateEvents]),
			);
		} catch (error) {
			console.error("Failed to push UI refresh after sync", error);
		}
	}
};

// THE REPAIR PASS: the gate, the rebuild, and the log. Nothing is published -
// see rebuildSeasonAggregates.ts for the field incident that settled that.
//
// Shared by the two places that run it: after a remote apply that brought
// games or the rows summed from them, and when a synced league connects and
// catches up. The connect pass is the one that heals a league already sitting
// on a wrong number, since the apply pass only fires on a device receiving a
// sim.
//
// Never while a resync is replaying the log (the replay is authoritative and
// mid-flight), and never while a day is missing from this device: a rebuild
// from an incomplete games store is a rebuild from a lie.
//
// Throttled, because it reads every game of the season. A burst of applies -
// a catch-up walk, or a day arriving record by record - would otherwise
// re-read the whole log per record to reach the same answer. The connect pass
// ignores the throttle: it is the one that has to run.
const REPAIR_MIN_GAP_MS = 30_000;
let lastRepairAt = 0;

// And never while this device is writing something of its own, or has written
// it and not queued it for the room yet. What the repair writes isn't ours to
// send, so the row is dropped from what goes up - which took a result still on
// its way out with it. It is put off then, and by the gap above: dropped, a
// record that came in wrong stayed so till a league mate's next change.
const REPAIR_AGAIN_MS = 3000;
let repairTimer: ReturnType<typeof setTimeout> | undefined;
const repairLater = (ms: number) => {
	repairTimer ??= setTimeout(async () => {
		repairTimer = undefined;
		if (!getSyncEngine()) {
			return;
		}
		// (Not under a game being watched: refreshAfterApply.)
		if (isInLivePlayback()) {
			repairLater(REPAIR_AGAIN_MS);
			return;
		}
		const changed = await repairAggregatesFromGames("later");
		if (changed && !isInLivePlayback() && !holdsPhasePaint()) {
			await toUI("realtimeUpdate", [["gameSim"]]);
		}
	}, ms);
};

// Whether it changed anything.
export const repairAggregatesFromGames = async (
	reason: "apply" | "connect" | "later",
): Promise<boolean> => {
	if (getSyncEngine()?.isResyncing()) {
		return false;
	}
	const sinceLast = Date.now() - lastRepairAt;
	if (reason === "apply" && sinceLast < REPAIR_MIN_GAP_MS) {
		repairLater(REPAIR_MIN_GAP_MS - sinceLast);
		return false;
	}
	let changed = false;
	const free =
		!changeTracker.midway() &&
		changeTracker.size() === 0 &&
		(await writeIfFree(async () => {
			lastRepairAt = Date.now();
			changeTracker.beginApply();
			try {
				const stranded = await findStrandedScheduleRows();
				if (stranded.gids.length > 0) {
					return;
				}
				const report = await rebuildSeasonAggregates();
				changed =
					report.recordsFixed.length > 0 ||
					report.playoffFlagsFixed.length > 0 ||
					report.statsRowsFixed > 0 ||
					report.gameStampsFixed > 0;
				const summary = describeRebuild(report);
				if (summary !== undefined) {
					console.log(summary);
					syncDebugLog("sync:rebuild-aggregates", {
						reason,
						fixed: report.recordsFixed,
						held: report.recordsHeld,
						statsFixed: report.statsRowsFixed,
						statsHeld: report.statsRowsHeld,
						gameStampsFixed: report.gameStampsFixed,
					});
				}
			} catch (error) {
				console.error("Season aggregate rebuild failed", error);
			} finally {
				changeTracker.endApply();
			}
		}));
	if (!free) {
		repairLater(REPAIR_AGAIN_MS);
	}
	return changed;
};

// A LEAGUE-MATE'S LIVE SIM, ARRIVING. Its result is meant to be watched, not
// read: the device that simmed it stamps the game's replay row live (liveAt -
// see play.ts) and that row travels with the result. The result usually lands
// here well AHEAD of the broadcast that pulls this device in to watch it - the
// broadcast goes live only once its whole play-by-play has uploaded - and a
// result landing with nothing yet held repainted the score bar, the ticker and
// the status line with the final before the game had even started on this
// screen. So the moment one arrives, before anything repaints, connect.ts is
// told and holds the paint as a watcher would.
//
// Only the result's own arrival (or the marker landing just ahead of it)
// counts: the same row touched again later - the chat saved into it at the
// final buzzer - must not freeze the header over a game long since over here.
// Nor does a stale one, re-synced long after (a catch-up, a restore).
const LIVE_RESULT_FRESH_MS = 30 * 60 * 1000;
export const noticeLiveResults = async (changeset: Changeset) => {
	for (const change of changeset.changes) {
		if (change.store !== "liveGamePlayByPlay" || change.type !== "put") {
			continue;
		}
		const gid = change.value?.gid;
		const liveAt = change.value?.liveAt;
		if (typeof gid !== "number" || typeof liveAt !== "number") {
			continue;
		}
		if (roomNow() - liveAt > LIVE_RESULT_FRESH_MS) {
			continue;
		}
		const carriesResult = changeset.changes.some(
			(c) => c.store === "games" && c.type === "put" && c.id === gid,
		);
		if (!carriesResult) {
			try {
				if (await playedGame(gid)) {
					continue;
				}
			} catch {
				continue;
			}
		}
		// (The newest story here before it lands: whatever comes with it - a
		// clinch, the season's end - is from its tip-off. A read, kept on this
		// device only, for the pages - see liveEventMark.)
		await markLiveEvents(gid);
		noticeLiveResult(gid, liveAt);
	}
};

// A remote-apply summary computed from a changeset's records: which refreshes
// the receiving device owes. Same classification applyChangeset derives while
// it applies, for callers (v2) that apply records elsewhere.
export const summarizeChangesetForRefresh = (
	changeset: Changeset,
): {
	touchedSeason: boolean;
	touchedGameAttributes: boolean;
	touchedGames: boolean;
	touchedPhase: boolean;
	touchedStatus: boolean;
	touchedStores: Set<Store>;
} => {
	const summary = {
		touchedSeason: false,
		touchedGameAttributes: false,
		touchedGames: false,
		touchedPhase: false,
		touchedStatus: false,
		touchedStores: new Set<Store>(),
	};
	for (const change of changeset.changes) {
		summary.touchedStores.add(change.store);
		if (change.store === "gameAttributes") {
			summary.touchedGameAttributes = true;
			if (change.id === "phase" || change.id === "nextPhase") {
				summary.touchedPhase = true;
			}
			if (change.id === "season") {
				summary.touchedSeason = true;
			}
			if (change.id === "daysLeft") {
				summary.touchedStatus = true;
			}
		} else if (
			(change.store === "games" || change.store === "schedule") &&
			!isCollegeGameChange(change)
		) {
			summary.touchedGames = true;
		}
	}
	return summary;
};

// cache flush. Recording is suppressed so we don't re-broadcast what we just
// received. If gameAttributes changed, the in-memory `g` mirror is refreshed.
// Records that arrived as patches, made whole from this device's own copy -
// the record the sim that wrote them started from, since versions apply in
// order. Changes in place (value set, patch removed), so whatever reads the
// changeset after the apply sees whole records. Throws when a patch can't be
// laid on this device's copy: applying anything else would fork the league,
// so the version waits, as one that can't be read does.
//
// `loose` (a walk on through the room's head, see REPLAY_THROUGH_KEY in
// v2/applyVersion.ts): a patch that doesn't line up is laid loosely
// (applyPatch's loose), and one for a record this device doesn't have is
// dropped - the record is one a later version in the walk removes, as the room
// had it when the patch was made. Each change that didn't line up goes to
// `onMisfit`.
//
// `whatFits`: the same, but only what lines up is laid (applyPatch's whatFits).
export const expandPatches = async (
	changes: SyncChange[],
	lookup?: LocalLookup,
	{
		loose = () => false,
		whatFits = false,
		onMisfit,
	}: {
		loose?: (change: SyncChange) => boolean;
		whatFits?: boolean;
		onMisfit?: (change: SyncChange) => void;
	} = {},
): Promise<void> => {
	for (let i = 0; i < changes.length; i++) {
		const change = changes[i]!;
		if (change.type !== "put" || change.patch === undefined) {
			continue;
		}
		let local: unknown;
		if (lookup) {
			local = await lookup(change.store, change.id);
		} else {
			local = await storeAPI(change.store)?.get(change.id);
			if (local === undefined) {
				try {
					local = await (idb.league as any).get(change.store, change.id);
				} catch {
					// No such row here either.
				}
			}
		}
		if (local === undefined) {
			if (whatFits || loose(change)) {
				onMisfit?.(change);
				changes.splice(i, 1);
				i -= 1;
				continue;
			}
			throw new PatchMismatchError(
				`A patch arrived for ${change.store} ${change.id}, which this device doesn't have`,
			);
		}
		try {
			change.value = applyPatch(local, change.patch);
		} catch (error) {
			const lay = loose(change)
				? { loose: true }
				: whatFits
					? { whatFits: true }
					: undefined;
			if (!lay || !(error instanceof PatchMismatchError)) {
				throw error;
			}
			onMisfit?.(change);
			change.value = applyPatch(local, change.patch, lay);
		}
		delete change.patch;
	}
};

export const applyChangeset = async (
	changesetInput: Changeset,
	{ refreshUI = true }: { refreshUI?: boolean } = {},
): Promise<void> => {
	if (changesetInput.changes.length === 0) {
		return;
	}
	await expandPatches(changesetInput.changes);

	// Players written by an older build, and its releasedPlayers rows, in the
	// shape this build stores (see normalizeRecords.ts)
	const changeset: Changeset = {
		...changesetInput,
		changes: await upgradeLegacyChanges(changesetInput.changes),
	};

	// Refuse to write a remote changeset into a cache that doesn't belong to the
	// connected league (e.g. a session that outlived a league switch). Throwing
	// keeps the watermark pinned, so the entry re-applies once the right league
	// is loaded instead of being lost.
	if (!checkApplyGuard()) {
		throw new Error(
			"Refusing to apply a remote change: the loaded league is not the one this sync session belongs to.",
		);
	}

	// Anything this device could still undo was done on a league that no
	// longer exists once someone else's changes land on top of it.
	local.undoLog.invalidateAll();

	// THE DAY-CONTIGUITY GUARD. A changeset that plays day D of the current
	// season must not land on a device that still has an EARLIER day unplayed:
	// applying it forks the league - records, stats and standings that include
	// day D but not day 11 - and the fork looks healthy on every position
	// check, which is how a device once spent an evening a day behind the room
	// with no idea. Missing data has exactly one honest response: stop, keep
	// the watermark pinned below this entry (the throw does that), flag the
	// durable repair marker, and let the checkpoint heal walk history forward
	// IN ORDER. Every engine bug that skips an entry - an abandoned batch, a
	// watermark banked too far, a dedup gone wrong - funnels through here,
	// because this is the one check made against the DATA rather than against
	// the bookkeeping that failed.
	await guardDayContiguity(changeset);

	// A league-mate's live game among these: hold the paint before it lands.
	await noticeLiveResults(changeset);

	let touchedGameAttributes = false;
	let touchedPhase = false;
	let touchedGames = false;
	// Per-record failures, collected instead of aborting the whole changeset at
	// the first one. Aborting mid-changeset left PARTIAL state applied: everything
	// before the bad record stuck (e.g. a day's game rows), everything after it
	// never ran (that day's schedule deletes) - and when the failure was
	// deterministic, every retry repeated the same split forever. That surfaced in
	// the field as a whole day's games showing BOTH played (box scores, records)
	// AND still unplayed in the schedule, on the one device where a record
	// happened to fail. Now every healthy record lands, and the aggregate throw at
	// the end still pins the watermark so the failed records retry.
	const failures: string[] = [];
	// Writes declined because they would have moved a monotonic field backwards.
	// Not per-record failures: the changeset is not retried for these (a retry
	// would decline them again). They mean this device applied something out of
	// order, so they trigger a full ordered re-read instead.
	const regressions: string[] = [];
	// The season increment (rollover to preseason) needs special handling: the
	// simmer re-fills its whole cache after it (finalize does idb.cache.fill()),
	// because several stores are season-scoped. A receiver must do the same or
	// its cache accumulates stale prior-season rows forever.
	let touchedSeason = false;
	// The free-agency countdown ("28 days left") and the draft-progress text are
	// driven by `local.statusText`, which only updates when someone calls
	// updateStatus(). The simming device does that itself; a device that merely
	// RECEIVES the daysLeft/phase change must refresh it too, or its status line
	// stays frozen on the old day even though g.daysLeft advanced.
	let touchedStatus = false;
	// Which stores this changeset touched, for view-refresh events that only some
	// stores need (draft lottery, retired jerseys, All-Star contests, scheduled
	// events) - so a follower sitting on those pages refreshes like the author.
	const touchedStores = new Set<Store>();

	// Apply each write, then IMMEDIATELY forget just that record from the change
	// tracker. We deliberately do NOT globally suppress recording during the
	// apply: a global flag would also swallow the writes of a local sim running
	// at the same time (e.g. right after this device takes over simming while
	// still catching up), leaving that sim unpublished. Forgetting only our own
	// applied records keeps a concurrent local action's other writes intact.
	// beginApply only tells the invisible-write CANARY these writes are expected
	// to be uncaptured - it does not suppress recording.
	// The season and phase this changeset belongs to, if it says. A phase is
	// only comparable within a season (see regressionReason), and a changeset
	// that crosses a season boundary writes both.
	let changesetSeason: number | undefined;
	let changesetPhase: number | undefined;
	for (const change of changeset.changes) {
		if (change.store === "gameAttributes" && change.type === "put") {
			const value = change.value as { key?: string; value?: unknown };
			if (value?.key === "season" && typeof value.value === "number") {
				changesetSeason = value.value;
			}
			if (value?.key === "phase" && typeof value.value === "number") {
				changesetPhase = value.value;
			}
		}
	}

	// A changeset that DECLARES where it belongs, and declares somewhere the
	// league has already been, is old history arriving late - and it must be
	// declined WHOLE, before anything applies. This is the live-path defence
	// against the log's ugliest failure: a bulk advance stuck in some device's
	// outbox for days gets re-published with fresh timestamps every time that
	// device opens the app, every other device's live listener reassembles it,
	// and the changeset-level guard used to decline only its two little phase/
	// season writes while the THOUSANDS of writes riding along (draft-era
	// rosters, schedule, finances) sprayed across the live league in front of
	// the user. Declining per-change protected the phase and nothing else; a
	// season rollover is one atomic story and it is either current or junk.
	//
	// Two tells, same as regressionReason: declaring a (season, phase) the
	// league has long moved past, or a season-less multi-phase jump forward (a
	// real advance is one changeset, one phase). ONE phase behind is different
	// - that is the straggler shape: a batch abandoned with chunks missing
	// whose author came back while the room advanced once, and its data is
	// real missed history, so it keeps the old treatment (data applies, the
	// phase write alone is declined per-change below). Negative phases
	// (fantasy/expansion drafts) are special interludes and exempt, and a
	// replay orders the whole log itself so it needs no guard here.
	//
	// The decline also flags a repair pass: if anything in the declined
	// changeset WAS real history this device is missing, the ordered replay
	// delivers it in its true position - the one place it can't do harm.
	if (
		!getSyncEngine()?.isResyncing() &&
		changesetPhase !== undefined &&
		changesetPhase >= 0 &&
		g.get("phase") >= 0
	) {
		const localSeason = g.get("season");
		const localPhase = g.get("phase");
		const incoming = phaseOrder(changesetSeason ?? localSeason, changesetPhase);
		const localOrder = phaseOrder(localSeason, localPhase);
		const farBehind =
			incoming !== undefined &&
			localOrder !== undefined &&
			incoming < localOrder - 1;
		const phantomJump =
			changesetSeason === undefined && changesetPhase > localPhase + 2;
		if (farBehind || phantomJump) {
			console.error(
				`[sync] Declined an entire changeset (${changeset.changes.length} writes) as displaced old history: it declares season ${changesetSeason ?? localSeason} phase ${changesetPhase}, but the league is at season ${localSeason} phase ${localPhase}.`,
			);
			try {
				getSyncEngine()?.markResyncNeeded();
			} catch {
				// Best effort.
			}
			return;
		}
	}

	changeTracker.beginApply();
	try {
		for (const change of orderChangesForApply(changeset.changes)) {
			// Never let a peer's per-device/personal state (their controlled team,
			// their in-progress/saved trades) overwrite ours - also protects catch-up
			// replays of older, unfiltered history that predates this exclusion.
			if (isDeviceLocal(change.store, change.id)) {
				continue;
			}

			// gameAttributes are ordered last as the changeset's COMMIT POINT (see
			// orderChangesForApply): a season/phase flip must never land while some
			// of its data records failed, or the app looks at the new season/phase
			// with holes in its data. Withhold them when anything failed - the
			// aggregate throw below pins the watermark, and the retry applies them
			// once the data goes through.
			if (change.store === "gameAttributes" && failures.length > 0) {
				continue;
			}

			// A write that would move a monotonic field backwards is stale, whatever
			// the ordering machinery thinks. Decline it rather than corrupt the
			// record, and ask for a full ordered re-read so the true state lands.
			// See regressionReason.
			//
			// NEVER during a replay. A resync walks the log oldest-first, so it
			// legitimately moves the phase backwards every time it crosses a season
			// boundary - and the guard would then decline the newer entries that
			// put it right, leaving the league stranded wherever the replay
			// happened to reach. That is not hypothetical: it dropped a device into
			// free agency in the middle of a regular season. The replay is ordered
			// and authoritative; whatever it ends on is the truth.
			let regression: string | undefined;
			if (!getSyncEngine()?.isResyncing()) {
				try {
					regression = await regressionReason(change, changesetSeason);
				} catch {
					// Never let the guard itself block an apply.
				}
			}
			if (regression !== undefined) {
				regressions.push(regression);
				continue;
			}

			const api = storeAPI(change.store);

			try {
				if (change.type === "delete") {
					// Delete the row matching the incoming logical identity, not our own
					// `rid`. For teamSeasons/teamStats the author's `rid` addresses a
					// DIFFERENT row here (rids diverge across devices), so a raw
					// delete-by-rid silently erased unrelated, much older seasons. When an
					// identity snapshot is present, resolve the local `rid` via the unique
					// index; if no row matches, it's already gone - a safe no-op.
					const rule = RECONCILE_BY_IDENTITY[change.store];
					if (rule) {
						if (change.value !== undefined) {
							const existing = await findByIdentity(
								rule,
								change.store,
								change.value,
							);
							if (existing !== undefined) {
								await api.delete(rule.pk(existing));
								changeTracker.forget(change.store, rule.pk(existing));
							}
						}
						// No identity snapshot (the deleted row wasn't in the author's cache
						// - rare): deleting by the raw autoincrement id could erase an
						// UNRELATED row on a device whose keys diverged. A lingering stale
						// row is recoverable; a wrong-row delete is not. Skip.
					} else if (
						DELETE_BY_CONTENT.has(change.store) &&
						change.value !== undefined
					) {
						// No stable logical key, but the snapshot's CONTENT identifies the
						// row: delete the local row that matches it, wherever its diverged
						// autoincrement id put it. Check the cache first, then disk (the
						// scheduledEvents cache only holds the current season's rows). Fall
						// back to the raw id only when nothing matches (pre-snapshot history).
						const pkField = storeInfos[change.store].pk;
						let match = (await api.getAll()).find((row: any) =>
							rowMatchesSnapshot(row, change.value, pkField),
						);
						if (match === undefined && idb.league) {
							try {
								match = (await (idb.league as any).getAll(change.store)).find(
									(row: any) => rowMatchesSnapshot(row, change.value, pkField),
								);
							} catch {
								// Read failed - fall through to the raw-id fallback.
							}
						}
						if (match !== undefined) {
							await api.delete(match[pkField]);
							changeTracker.forget(change.store, match[pkField]);
						} else if (!DELETE_BY_CONTENT_NO_FALLBACK.has(change.store)) {
							await api.delete(change.id);
							changeTracker.forget(change.store, change.id);
						}
					} else {
						await api.delete(change.id);
						changeTracker.forget(change.store, change.id);
					}
				} else {
					// Watch-list flags are personal: each user shortlists players for
					// their own team, so a synced player record must never carry another
					// device's watch color onto this one. Keep whatever watch THIS device
					// has for the player (including none) before applying the record.
					if (change.store === "players" && change.value) {
						await preserveOwnMarks(change.value);
						await noteInjuryApply(change.value, {});
					}

					// A played game must never become scheduled again. During the
					// playoffs every sim REWRITES the whole schedule from its device's
					// local knowledge (setSchedule clear + re-add, playoff gids
					// preserved), so a device that finishes a live game while behind on
					// applies broadcasts schedule rows for games other devices already
					// played - and, arriving later in the log, those puts resurrected
					// the rows everywhere AND their forget() swallowed the
					// not-yet-published local deletions. If this gid already has a
					// saved result, the row is refused and any pending local intent
					// (the deletion) is left alone to publish.
					if (change.store === "schedule") {
						const gid = change.value?.gid ?? change.id;
						const played = await playedGame(gid as number);
						if (played) {
							continue;
						}
					}

					// An awards row authored on a build from before the custom-awards
					// upgrade arrives in the old shape, and there is no migration
					// between a changeset and the store. Convert it here rather than
					// letting one season take down every page that reads award
					// history. See normalizeAwardsRow.
					if (change.store === "awards" && change.value) {
						change.value = normalizeAwardsRow(change.value);
					}

					// Merge concurrent playoff-series knowledge instead of letting a
					// stale row clobber real results (see mergePlayoffSeries). If local
					// knowledge improved the incoming row, the merged row is
					// RE-RECORDED (inside a capture window) instead of forgotten, so
					// the correction publishes back to the room and the stale author
					// converges too - the merge is a monotonic join, so this settles
					// instead of echoing.
					if (change.store === "playoffSeries" && change.value) {
						const localRow = await api.get(change.id);
						const { merged, altered } = mergePlayoffSeries(
							localRow,
							change.value,
						);
						if (altered) {
							await changeTracker.runCaptured(async () => {
								await api.put(merged);
							});
							touchedStores.add(change.store);
							continue;
						}
					}

					const rule = RECONCILE_BY_IDENTITY[change.store];
					let writtenPk: number | string;
					if (rule) {
						// Logically-keyed row: land it on its identity, never on top of an
						// unrelated row that happens to hold the author's diverged pk.
						writtenPk = await applyIdentityPut(
							change.store,
							rule,
							change.value,
						);
					} else {
						writtenPk = await api.put(change.value);
					}
					// Forget the pk the row was ACTUALLY written under - it can differ from
					// the author's `change.id` when keys diverged, and forgetting the raw
					// `change.id` would both leave our own write pending (re-broadcast echo)
					// and potentially swallow an unrelated concurrent local edit that
					// happens to sit at the author's pk.
					changeTracker.forget(change.store, writtenPk);
				}
			} catch (error) {
				// Name the exact record that failed (a deterministic apply failure
				// retries forever; an anonymous error would make the poison record
				// undiagnosable from the field), but keep applying the REST of the
				// changeset - see `failures` above.
				const detail = `${change.store}/${String(change.id)} (${change.type}): ${
					error instanceof Error ? error.message : String(error)
				}`;
				console.error(`Apply failed at ${detail}`, error);
				failures.push(detail);
				continue;
			}
			touchedStores.add(change.store);

			if (change.store === "gameAttributes") {
				touchedGameAttributes = true;
				if (change.id === "phase" || change.id === "nextPhase") {
					touchedPhase = true;
				}
				if (change.id === "season") {
					touchedSeason = true;
				}
				if (change.id === "daysLeft") {
					touchedStatus = true;
				}
			} else if (
				(change.store === "games" || change.store === "schedule") &&
				!isCollegeGameChange(change)
			) {
				touchedGames = true;
			}
		}
	} finally {
		changeTracker.endApply();
	}

	await refreshAfterApply({
		touchedSeason,
		touchedGameAttributes,
		touchedGames,
		touchedPhase,
		touchedStatus,
		touchedStores,
		refreshUI,
		// v1 applies are per-record and can leave phantom/stranded schedule rows;
		// the sweep is their healer. v2 applies are atomic, so it never runs there.
		sweepGames: true,
		// A record that failed to apply may be a game; nothing rebuilt from an
		// incomplete games store may be written, let alone published.
		rebuildAggregates: failures.length === 0,
		redirect: true,
	});

	// Declined at least one stale write, which means something reached this
	// device out of order. The records that were declined are still wrong
	// somewhere - re-read the whole log in order to settle them, and say so,
	// because silent corruption discovered days later is how this class of bug
	// has always been found.
	// Not during a full replay: it walks the whole log oldest-first, so declining
	// the old copies of records this device already has is the expected outcome,
	// not an anomaly. Reporting it there would also re-arm the marker the resync
	// is trying to clear, and resync forever.
	if (regressions.length > 0 && !getSyncEngine()?.isResyncing()) {
		console.error(
			`[sync] Declined ${regressions.length} stale write(s) that would have moved the league backwards: ${regressions.slice(0, 3).join("; ")}${regressions.length > 3 ? "; …" : ""}`,
		);
		try {
			getSyncEngine()?.markResyncNeeded();
		} catch {
			// Best effort.
		}
	}

	// Applied everything that could apply; NOW surface any per-record failures so
	// the sync engine pins the watermark below this changeset's entries and
	// retries them (idempotent re-apply). The healthy records above are already
	// in - a retry just re-puts them.
	if (failures.length > 0) {
		throw new Error(
			`Apply failed for ${failures.length} of ${changeset.changes.length} records: ${failures
				.slice(0, 3)
				.join("; ")}${failures.length > 3 ? "; …" : ""}`,
		);
	}
};

// ---------------------------------------------------------------------------
// Regression guard
//
// Everything above is about applying changesets in the order they were
// authored. That order is what makes record-level last-write-wins correct, and
// getting it wrong has now produced the same failure three separate ways: a
// bulk batch judged by a chunk its author re-uploaded later, a resync replaying
// by entry instead of by authoring unit, and a live entry landing mid-replay.
// Each was a real bug and each is fixed, but they share a shape - some path
// applies an old changeset over newer state - and the cost when one slips
// through is silent corruption a user finds days later: a phase snapping back
// to AFTER_DRAFT, a team's record going from 44-4 to 41-4.
//
// So stop relying only on getting the order right, and make an out-of-order
// write HARMLESS for the fields where "older" is provable from the data itself.
// A league's phase and a team's games played only ever move forward; a
// changeset that would move one backward is stale, whatever the ordering
// machinery believes. Refuse the write, say so, and ask for a full re-read of
// the log - which replays everything in order and lands on the true state.
//
// This also makes replay order-insensitive for these fields: applying old and
// new in any sequence converges on the newest, because the older one is simply
// declined.
//
// Deliberately narrow. Only fields that are monotonic by construction are
// guarded - guessing at players or game records would refuse legitimate edits.
// And a genuinely intended backwards move (God Mode rewinding a phase) is not
// lost: it is the newest entry in the log, so the resync this triggers replays
// it last and it wins.

// (season, phase) as one comparable number. Phase resets each season, so the
// season has to dominate.
const phaseOrder = (season: unknown, phase: unknown): number | undefined =>
	typeof season === "number" && typeof phase === "number"
		? season * 100 + phase
		: undefined;

// Would this write move a monotonic field backwards? Returns why, or undefined.
export const regressionReason = async (
	change: SyncChange,
	// The season this change's CHANGESET is for, when it names one.
	changesetSeason?: number,
): Promise<string | undefined> => {
	if (change.type !== "put" || !change.value) {
		return undefined;
	}

	if (change.store === "gameAttributes") {
		const value = change.value as { key?: string; value?: unknown };
		if (value.key === "phase") {
			// Scored against the season the change BELONGS to, not ours.
			//
			// This used to read the local season for both sides, which makes a
			// phase from another season a meaningless comparison: an old entry
			// carrying "free agency" scored as 2005-free-agency against our
			// 2005-regular-season and sailed through as a move FORWARD - then the
			// correct current phase was declined as a move backwards. A device
			// mid-regular-season ended up in free agency and stayed there.
			//
			// A changeset that crosses a season boundary writes the season too, so
			// the season is available on the same changeset; without it there is
			// nothing to compare and the safe answer is to allow the write. The
			// season's own guard below still blocks a genuine rewind.
			const season = changesetSeason ?? g.get("season");
			const incoming = phaseOrder(season, value.value);
			const local = phaseOrder(g.get("season"), g.get("phase"));
			if (incoming !== undefined && local !== undefined && incoming < local) {
				return `phase ${String(value.value)} in season ${season} is behind local ${g.get("season")} phase ${g.get("phase")}`;
			}

			// The other direction old history can wear a disguise: an entry from a
			// PREVIOUS season's offseason that never wrote a season (phases within a
			// season don't) reads as this season's free agency and sails through as
			// a big move forward. But a real advance is one changeset, one phase -
			// nothing legitimate jumps several phases in a single write. Allow a
			// margin of two for an entry or two lost in delivery (catch-up replays
			// stepwise anyway), keep the special negative phases (fantasy and
			// expansion drafts re-enter the ordinary sequence from odd angles) out
			// of it, and treat anything bigger as displaced history. Season
			// crossings are exempt: a rollover names its season and is judged above.
			const localPhase = g.get("phase");
			if (
				season === g.get("season") &&
				typeof value.value === "number" &&
				value.value >= 0 &&
				localPhase >= 0 &&
				value.value > localPhase + 2
			) {
				return `phase ${value.value} jumps ${value.value - localPhase} phases ahead of local phase ${localPhase} in one write`;
			}
		}
		if (value.key === "season") {
			const incoming = value.value;
			if (typeof incoming === "number" && incoming < g.get("season")) {
				return `season ${incoming} is behind local season ${g.get("season")}`;
			}
		}
		return undefined;
	}

	if (change.store === "teamSeasons") {
		const value = change.value as {
			tid?: number;
			season?: number;
			won?: number;
			lost?: number;
			tied?: number;
			otl?: number;
		};
		if (typeof value.tid !== "number" || typeof value.season !== "number") {
			return undefined;
		}
		const existing: any = await idb.cache.teamSeasons.indexGet(
			"teamSeasonsByTidSeason",
			[value.tid, value.season],
		);
		if (!existing) {
			return undefined;
		}
		const played = (row: any) =>
			(row.won ?? 0) + (row.lost ?? 0) + (row.tied ?? 0) + (row.otl ?? 0);
		const incoming = played(value);
		const local = played(existing);
		if (incoming < local) {
			return `tid ${value.tid} ${value.season} record ${value.won}-${value.lost} is behind local ${existing.won}-${existing.lost}`;
		}
	}

	return undefined;
};

// The played-game invariant: a schedule row whose gid already has a game record
// is a sync artifact - the game was simmed somewhere, so that schedule row
// should be gone. (gids are league-unique forever and the cache keeps schedule
// ids above game ids, so a gid collision can never be a legitimate future
// game.) Normally the sim's own schedule delete handles this, but a partially
// applied/abandoned changeset could leave the game row without its delete -
// seen in the field as a whole day's games showing both played AND upcoming on
// one device. Runs after game-touching applies and once per connect; deletes
// through the cache so it's captured (a no-op on healthy devices) and flushed.
// The college level's too: its rows are a list of their own, and its games leave
// memory once they are saved, so those are looked up on disk.
export const sweepPhantomScheduleRows = async (): Promise<number> => {
	const [scheduleRows, gameRows, collegeRows, collegeGames] = await Promise.all(
		[
			idb.cache.schedule.getAll(),
			idb.cache.games.getAll(),
			idb.cache.collegeSchedule(),
			idb.cache.collegeGamesByKey(),
		],
	);
	const playedGids = new Set(gameRows.map((game) => game.gid));
	if (collegeRows.length > 0) {
		for (const gid of Object.keys(collegeGames)) {
			playedGids.add(Number(gid));
		}
		let first = Infinity;
		let last = -Infinity;
		for (const { gid } of collegeRows) {
			first = Math.min(first, gid);
			last = Math.max(last, gid);
		}
		for (const gid of await idb.league.getAllKeys(
			"games",
			IDBKeyRange.bound(first, last),
		)) {
			playedGids.add(gid);
		}
	}
	let removed = 0;
	for (const row of [...scheduleRows, ...collegeRows]) {
		if (playedGids.has(row.gid)) {
			await idb.cache.schedule.delete(row.gid);
			removed += 1;
		}
	}
	if (removed > 0) {
		console.log(
			`Removed ${removed} already-played game(s) from the schedule (sync self-heal)`,
		);
	}
	return removed;
};

// The forward-progress invariant: a league plays its days in order, deleting
// each schedule row as that game is simmed. So an UNPLAYED row can never sit on
// a day EARLIER than a day that has already been played. When one does, this
// device missed that whole day's changeset - it received neither the games nor
// the schedule deletes - while later days arrived normally.
//
// This is the one corruption sweepPhantomScheduleRows cannot see. That sweep
// matches a schedule row against an existing game; here there is no game to
// match, precisely because the games never landed.
//
// Left alone it is much worse than a hole in the game log. getSchedule takes
// "today" from the first row in the schedule, and schedule rows are keyed by
// gid, so the missed day sorts first and the device is pinned on it: it lists
// that day's matchups as upcoming, the Play button offers to sim a day the rest
// of the league finished long ago, and the games it would write carry gids that
// already have results everywhere else.
export const findStrandedScheduleRows = async (): Promise<{
	gids: number[];
	days: number[];
	maxPlayedDay: number | undefined;
}> => {
	const [scheduleRows, gameRows] = await Promise.all([
		idb.cache.schedule.getAll(),
		// Current season only - that's what the cache holds, and it's the only
		// season with a schedule.
		idb.cache.games.getAll(),
	]);

	let maxPlayedDay: number | undefined;
	for (const game of gameRows) {
		// Older games predate the day field.
		if (
			game.day !== undefined &&
			(maxPlayedDay === undefined || game.day > maxPlayedDay)
		) {
			maxPlayedDay = game.day;
		}
	}
	if (maxPlayedDay === undefined) {
		return { gids: [], days: [], maxPlayedDay };
	}

	const gids: number[] = [];
	const days = new Set<number>();
	for (const row of scheduleRows) {
		// Strictly earlier: a row on the max played day is just an unfinished
		// slate, which is normal while a day is being simmed.
		if (row.day !== undefined && row.day < maxPlayedDay) {
			gids.push(row.gid);
			days.add(row.day);
		}
	}

	return { gids, days: [...days].sort((a, b) => a - b), maxPlayedDay };
};

// Last resort, once a full resync has failed to recover the missed day: drop
// the stranded rows. The games themselves are unrecoverable at that point - no
// local computation can invent results the rest of the league already agreed on
// - but leaving the rows is the actively dangerous half. Removing them puts
// this device back on the league's real day and makes it impossible for it to
// re-sim a day everyone else has already played.
export const dropStrandedScheduleRows = async (
	gids: number[],
): Promise<number> => {
	let removed = 0;
	for (const gid of gids) {
		await idb.cache.schedule.delete(gid);
		removed += 1;
	}
	return removed;
};
