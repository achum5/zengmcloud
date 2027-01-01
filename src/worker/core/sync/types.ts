import type { ClaimBeatTarget } from "../../../common/stepBeat.ts";
import type { RunBeatTarget } from "../../../common/runBeat.ts";
import type { AdvanceClaimDoc } from "./advanceClaimPolicy.ts";
import type { SimDayAnswer, SimDayRequest } from "./simDayClaimPolicy.ts";
import type { Changeset } from "./changeset.ts";
import type { PatchSet } from "./fieldPaths.ts";
import type {
	LiveScore,
	LiveSync3D,
	SyncedAutoPlay,
} from "../../../common/types.ts";
import type { LateNotice } from "./lateNotices.ts";
import type { SyncNotification } from "./notifications.ts";
import type { LeaguePosition } from "./leaguePosition.ts";
import type { LiveGameChatMessage } from "../../../common/liveGameChat.ts";
import type {
	LeagueServer,
	OrderAnswer,
	SentOrder,
	ServerOrder,
} from "../../../common/leagueServer.ts";

// One device's push registration in a league room, stored at
// leagues/{code}/members/{uid}. The Cloud Function reads these to know where to
// send pushes (and which team each person manages, for targeting).
export type SyncMember = {
	fcmToken: string;
	name: string;
	// The team this device currently manages (its userTid), so notifications can
	// be targeted to the people a change actually affects.
	tid: number;
	// Its school on the college level (the one it coaches, or coaching none,
	// follows), so that school's games reach it (by its tid); null for none.
	// Absent from devices on builds before it.
	sid?: number | null;
};

// One entry in the shared change log - a changeset one device produced, tagged
// with who made it and its ordering position. This is what gets stored in
// Firestore (or any transport) and replayed to every client.
export type ChangesetEntry = {
	// Unique per entry, for dedup / idempotency.
	id: string;
	// Which client produced it (so clients skip their own).
	authorId: string;
	// Monotonic ordering position, assigned by the transport/server.
	seq: number;
	// e.g. "main.proposeTrade" - for debugging/inspection.
	action: string;
	// The changes themselves, for a single-doc entry. Empty ({ changes: [] }) on
	// a payload-part entry (see payloadPart) - the real content is in the joined
	// parts.
	changeset: Changeset;

	// Bulk changes (e.g. a simulation) are too big for one Firestore doc, so the
	// author splits them into chunks that share a batchId. Receivers buffer
	// chunks until all `chunkCount` have arrived, then apply the reassembled
	// changeset. Absent on normal (single-doc) changes.
	batchId?: string;
	chunkIndex?: number;
	chunkCount?: number;

	// New-format bulk chunk: a slice of the SERIALIZED whole changeset, split at
	// the string level. Unlike the legacy per-record chunking (which shipped
	// each chunk as its own valid changeset), this can carry a record of ANY
	// size - a single record bigger than one Firestore doc previously produced
	// an unshippable chunk that wedged the upload queue forever. Receivers
	// concatenate all parts of a batch in index order, then deserialize.
	// Entries without this field are legacy record-level chunks and are still
	// applied the old way.
	payloadPart?: string;

	// Display metadata for the sync-activity page, carried on payload-part
	// entries because their content is not independently parseable: how many
	// records the whole batch touches, and which gameAttributes keys it carries.
	records?: number;
	attrs?: string[];
	// When the change was made (the author's clock, ms), for the same page. On
	// a v2 entry `seq` is the version number, not a time.
	at?: number;

	// A piece of a change too big to queue whole, after its first (see
	// sync/v2/payloadParts.ts): never thrown away as a stale advance - the
	// pieces before it are the room's already. This device's queue only.
	continues?: boolean;
	// Its size was looked at when it was queued: cut then, if it needed it.
	// This device's queue only; absent on entries from older builds.
	cut?: boolean;
	// The copy of the sync engine that queued it (one per start of the game
	// on this device). A later copy finds entries an earlier one left behind
	// and can't take their data for granted (v2/engine.ts settleEarlierRuns).
	// This device's queue only; absent on entries from older builds.
	queuedBy?: string;
	// Queued while a ready-up step this device claimed was running or
	// waiting for the room (v2/engine.ts step hold): its records are in this
	// copy's memory only, never saved, until the room takes the step. Names
	// the hold. This device's queue only.
	heldFor?: string;
	// Written to the queue just before each try at publishing it: the
	// version it went for and the stamp it went with. A try whose answer was
	// lost may have landed; the room's version carrying this exact stamp from
	// this device is this entry, and it is never published a second time.
	// `part`: of one too big for one version, how many of its records went, its
	// settings last (v2/payloadParts.ts). This device's queue only.
	sent?: { version: number; at: number; part?: number };
	// A move of players or picks, or a sim: every record it wrote as it was
	// before it (null: not there), by "store:id" - what it was made from, kept
	// up to date as versions land under it. If the room gives one of them to
	// somebody else first, or has played the same game, it is taken back to
	// these (v2/moves.ts). This device's queue only.
	before?: Record<string, unknown>;
	// The same of a sim's records, where it is known what the sim changed in
	// them: what sets those fields back (fieldPaths.ts undoOf). Present, empty or
	// not, on every sim that can be taken back. This device's queue only.
	undo?: Record<string, PatchSet[]>;
	// The same of an edit's records, which can't be taken back, where it changed
	// a list: what sets those fields back. For laying it over what got in before
	// it (mergeRows.ts). This device's queue only.
	was?: Record<string, PatchSet[]>;
	// Being taken back with this version, which it lost to: off the queue once
	// that version is here. Written before it is applied, so an app closed
	// between the two doesn't put the move back. This device's queue only.
	takenBackAt?: number;
};

// A live-sim broadcast in progress. Whoever live-sims a game - the person in
// charge of simming or anyone playing out their own - publishes the (immutable)
// play-by-play once, then heartbeats a moving cursor; every other device
// navigates to the live game and replays in lockstep, seeing exactly what the
// simmer sees (until they leave). Stored at leagues/{code}/control/
// liveBroadcast (the cursor/meta) with the payload split across
// control/liveBroadcastData{i} docs (see FirebaseTransport). `expiresAt` is a
// lease so a simmer that crashes mid-broadcast can't lock followers forever, by
// the room's clock (roomNow): devices' own can be minutes apart.
export type LiveBroadcastMeta = {
	holderId: string;
	active: boolean;
	gid: number;
	byName: string;
	// "PHO @ DAL" - what the pill shows, stamped by the broadcaster so viewers
	// don't need the game record just to label a button.
	label?: string;
	// Events the broadcaster has consumed so far - the lockstep position followers
	// seek to. Always a deterministic pause boundary, so no drift.
	cursor: number;
	paused: boolean;
	speed: number;
	gameOver: boolean;
	// Distinguishes one broadcast from the next (so followers know when to re-load
	// the payload and re-navigate). The broadcaster's clock, ms.
	startedAt: number;
	// How many liveBroadcastData{i} docs make up the payload.
	chunkCount: number;
	// Server-relative ms (broadcaster's clock) until which this broadcast is
	// considered live. Re-stamped on every heartbeat; once it passes with no
	// update, followers treat the broadcast as ended (crash recovery).
	expiresAt: number;
	// Which picture the device in charge of simming is watching this game in
	// ("classic" or "3d"); everyone following sees the same one.
	view?: string;
	// Where its 3D court is (see LiveSync3D).
	sync?: LiveSync3D;
	// The score on the simmer's screen right now (see LiveScore).
	score?: LiveScore;
	// Home then away.
	tids?: [number, number];
	// The schedule day the game is on.
	day?: number;
	// Whether the game is in the playoffs.
	playoffs?: boolean;
	// Read from the room's one shared broadcast doc, the way builds before
	// several live games at once broadcast (its payload is in the old chunks).
	legacy?: boolean;
	// When this device got the doc (its clock, ms) - not stored.
	recvAt?: number;
};

// The subset of LiveBroadcastMeta a single write sets. Every write merges onto
// the shared doc and (in the transport) stamps holderId, so the security rule
// (holderId == auth.uid) always passes and only the broadcaster can write.
export type LiveBroadcastUpdate = {
	active?: boolean;
	gid?: number;
	byName?: string;
	// Dead field, still written as false. Broadcasts used to come in two kinds
	// and this said which; a device on a build that still reads it must not
	// inherit a leftover true from an older broadcast on the merged doc.
	optIn?: boolean;
	label?: string;
	cursor?: number;
	paused?: boolean;
	speed?: number;
	gameOver?: boolean;
	startedAt?: number;
	chunkCount?: number;
	expiresAt?: number;
	view?: string;
	sync?: LiveSync3D;
	score?: LiveScore;
	tids?: [number, number];
	day?: number;
	playoffs?: boolean;
};

// A live draft-lottery reveal in progress. Whoever runs the lottery (the
// simmer) heartbeats how many picks they've revealed so far; every other
// device replays the reveal in lockstep on its own lottery page. The lottery
// RESULT travels through the normal change log - this doc only carries the
// reveal position. `expiresAt` is a lease so a broadcaster that disappears
// mid-reveal can't hide the (already-synced) result from viewers forever.
export type LotteryRevealMeta = {
	holderId: string;
	active: boolean;
	season: number;
	// How many picks have been revealed so far (-1 = none yet).
	revealed: number;
	byName: string;
	// Distinguishes one reveal from the next (the broadcaster's clock, ms).
	startedAt: number;
	expiresAt: number;
	// Held by the league's own server, which shows a pick this often (ms) from
	// startedAt on, by the room's clock, and says nothing more of it.
	every?: number;
};

// The subset of LotteryRevealMeta a single write sets (merged onto the doc;
// the transport stamps holderId).
export type LotteryRevealUpdate = {
	active?: boolean;
	season?: number;
	revealed?: number;
	byName?: string;
	startedAt?: number;
	expiresAt?: number;
};

// Who currently holds sim authority - the one device allowed to advance the
// league (sim/draft/phase change). Stored at leagues/{code}/control/authority
// and watched by everyone, so all devices agree on who's in control. Undefined
// means nobody has claimed it yet (a brand-new room).
export type Authority = {
	holderId: string;
	holderName: string;
	// By the room's clock (roomNow), ms: until then the sim authority is
	// actively advancing the league - a sim/phase/draft that's running or still
	// uploading, and so not yet visible to followers via the change log. While
	// this is in the future, followers refuse conflict-prone edits (trades,
	// signings, roster/lineup changes) so a stale whole-record write can't clobber
	// the sim's results. It's a lease, so a simmer that crashes mid-sim can't lock
	// the room forever - it just expires.
	busyUntil?: number;
	// How far the holder's league has actually progressed. Followers compare it
	// against their own to notice they are missing data even when their sync
	// engine believes it is caught up - see leaguePosition.ts.
	position?: LeaguePosition;
	// The ready-up step the busy mark is for, when it is one (a step the
	// device in charge of simming claimed): the mark lasts only as long as
	// that step's claim is its holder's and beating (v2/engine.ts isRoomBusy).
	busyFor?: BusyStep;
	// Which run of the app marked it (instanceOwner.ts syncRunId): its page says
	// it is still there while the mark stands (runBeat.ts), and once it has gone
	// quiet nobody is simming any more (v2/engine.ts watchBusyMark).
	busyRun?: string;
	// The league has a server of its own, and that is who holds it
	// (leagueServer.ts).
	server?: LeagueServer;
};

export type BusyStep = { draftKey: string; pick: number; run: string };

// One device's draft ready state, stored under its uid in the shared
// control/draftReady doc. `untilPick` is the OVERALL pick number (1-based
// across the draft) this device is ready through; `draftKey` scopes it to one
// specific draft ("{season}-{phase}") so stale entries from a previous season
// never count; `tid` is the team this ready covers (readiness is counted per
// user team, so multi-device users can't deadlock or double-count the room).
//
// `tradeMark`: a ready that is taken back by the next trade a person's team
// makes ("Unready if a trade is made", a per-device choice) holds the
// league's userTradeMark from when it was given, and stands only while the
// league's is still that one (see entryStands in draftReady.ts). null for a
// ready that rides out trades - always written, never left out: a merge onto
// the doc keeps whatever field a new entry doesn't name.
export type DraftReadyEntry = {
	untilPick: number;
	draftKey: string;
	tid: number;
	name?: string;
	tradeMark?: string | null;
};

// One team's free-agency board: the ranked list of free agents (pids, best
// first) it wants a shot at on the next FA day. Published per device; the
// newest entry per team wins.
// One finished trivia game, as it travels between devices in a room. The
// `replay` field is what makes an entry more than a scoreline: it's enough to
// rebuild the exact board or team-season the author played.
export type TriviaScoreEntry = {
	id: string;
	game: string;
	ts: number;
	score: number;
	label: string;
	detail: string;
	progress?: { done: number; total: number };
	// Per-cell rarity points, in reading order; null = unsolved. Renders the
	// colored square block without needing the board itself.
	cells?: (number | null)[];
	replay?:
		| { kind: "grid"; code: string }
		| { kind: "team"; season: number; tid: number };
	// Who played it, stamped on publish.
	byName?: string;
	byTid?: number;
	// The team the game was ABOUT (roster quizzes), which is not the same thing.
	tid?: number;
	season?: number;
};

export type FaBoardEntry = {
	season: number;
	tid: number;
	pids: number[];
	at: number; // the room's clock (roomNow), newest-entry-per-team tiebreak
	name?: string;
	// In a league with a server of its own: how far above his normal price it
	// goes for some of them, in percent, by pid; how many of the ones ranked it
	// is to sign at most; and whether it was made out of free agency.
	offers?: Record<string, number>;
	most?: number;
	inSeason?: true;
};

// What a GM changes of theirs.
export type FaWants = Pick<FaBoardEntry, "pids" | "offers" | "most">;

// A team's draft board (see draftBoard.ts).
export type DraftBoardEntry = Pick<
	FaBoardEntry,
	"tid" | "pids" | "at" | "name"
>;

export type OwnBoards = {
	fa?: FaBoardEntry | null;
	draft?: DraftBoardEntry | null;
};

export interface SyncSubscriber {
	// Handle one entry from the shared log. Returns whether it was applied.
	onEntry(entry: ChangesetEntry): Promise<boolean> | boolean;

	onError?(error: unknown): void;

	// Called after a batch of entries (e.g. a Firestore snapshot) has all been
	// processed - a safe point to advance the persisted watermark.
	onBatchProcessed?(): void;
}

// Pluggable backend. The engine talks only to this interface, so the same logic
// runs over an in-memory fake (tests) or Firebase (production).
// A periodic full-state checkpoint of the league, published by the sim
// authority. This is what makes recovery bounded FOREVER: a device too far
// behind for the delta log (or one whose gap was pruned away) restores the
// snapshot and replays only the tail since it, instead of needing a log that
// reaches back to wherever it left off. It is also what makes pruning the log
// safe at all.
export type RoomSnapshotMeta = {
	// The publisher's log watermark at publish time: the snapshot's state
	// contains every entry at or below this seq.
	seq: number;
	// Epoch ms when published.
	at: number;
	byName: string;
	chunkCount: number;
	position?: LeaguePosition;
	// Which set of chunk docs this snapshot's payload lives in. Every publish
	// writes a FRESH generation and only then points the meta at it, so a
	// publish in progress can never overwrite the payload the current meta
	// still refers to. Absent on snapshots from before generations existed,
	// which used one fixed set of doc ids and could be torn mid-publish.
	generation?: string;
};

// --- Sync v2 (version chain) wire types --------------------------------------

// The room's v2 pointer document. THE source of truth for a v2 room: `version`
// only ever moves by compare-and-set, so the chain cannot fork at the source.
export type V2StateDoc = {
	version: number;
	authorId: string;
	byName: string;
	at: number;
	// The action that produced the newest version (display/notifications).
	action?: string;
	// The newest version's serialized payload, carried inline when small so
	// receivers apply it straight off the pointer push with no further reads.
	// Large payloads (sim days) omit this and are fetched from chunk docs.
	inlineDelta?: string;
	// Newest full-state checkpoint, if any: which version it captures, how
	// many chunks its payload spans, and which publish generation the chunks
	// live under (absent for checkpoints from older builds).
	checkpointVersion?: number;
	checkpointChunkCount?: number;
	checkpointGeneration?: string;
};

export interface SyncTransport {
	readonly clientId: string;

	// Lightweight write used as a liveness check before risky local actions. If
	// this fails or times out, the caller should assume publishes are not safe.
	ping?(): Promise<void>;

	// What time the server has (ms), read some moment between sentAt and heardAt
	// on this device's clock (see roomClock.ts). Undefined: it didn't say.
	serverTime?(): Promise<
		{ sentAt: number; heardAt: number; serverAt: number } | undefined
	>;

	// Publish a locally-produced entry. The transport assigns `seq`, so callers
	// pass everything except that.
	publish(entry: Omit<ChangesetEntry, "seq">): Promise<void>;

	// Subscribe to the ordered stream of entries after our watermark (including
	// history we missed, then live updates). Returns an unsubscribe function.
	subscribe(subscriber: SyncSubscriber): () => void;

	// The most recent `n` entries, oldest-first. For the activity panel, so it
	// never reads the whole log. Optional so the test transport can skip it.
	fetchRecentEntries?(n: number): Promise<ChangesetEntry[]>;

	// Count of entries still after a watermark (cheap server aggregate), for the
	// catch-up progress total. Optional so the test transport can skip it.
	countEntriesSince?(sinceMs: number): Promise<number>;

	// Read entries after a server-timestamp, oldest-first. With `pageLimit`,
	// returns just one bounded page so a large backlog can be drained page by page.
	// Optional so the in-memory test transport can skip it.
	fetchEntriesSince?(
		sinceMs: number,
		pageLimit?: number,
	): Promise<ChangesetEntry[]>;

	// Move the watermark the live subscription starts from (called after the
	// backlog drain so the subscription's initial snapshot is just the live tail).
	updateSince?(ts: number): void;

	// The room's v1 checkpoint meta doc, still read so a room that has one can
	// be restored from it. Nothing writes these any more.
	fetchRoomSnapshotMeta?(): Promise<RoomSnapshotMeta | undefined>;

	// ---- Room <-> league binding --------------------------------------------
	// A room is claimed by exactly one league lineage, permanently. Claiming is
	// transactional first-writer-wins: the returned id is the room's binding
	// after the call, whether that is the id passed in (claim succeeded) or an
	// earlier claimant's (compare and refuse). Optional like everything else so
	// the in-memory test transports simply lack it.
	fetchRoomLeagueId?(): Promise<string | undefined>;
	claimRoomLeagueId?(leagueId: string): Promise<string>;

	// ---- Sync v2 (version chain) ------------------------------------------
	// All optional: the in-memory test transport and older builds simply lack
	// them, and a v2 room is only ever joined by code that checks.
	// The cloud's own answer, a read each time (askCloud.ts) - the head probe
	// must fail loudly rather than confirm a stale pointer. `listened`: what the
	// live listener last heard will do; costs nothing, and fails when the
	// client knows it is offline. `allowCache`: anything will.
	fetchRoomV2State?(options?: {
		allowCache?: boolean;
		listened?: boolean;
	}): Promise<V2StateDoc | undefined>;
	// Tear down and rebuild the backend connection - the first remedy for a
	// silently wedged channel (dead listeners + hanging reads).
	cycleNetwork?(): Promise<void>;
	// The escalation, for a wedge that cycling did not clear: discard the client
	// entirely, build a new one, and re-establish every listener on it. Roughly
	// what closing and reopening the app does, without closing the app.
	hardRestart?(): Promise<void>;
	// onError (optional) fires when the underlying listener terminates, so the
	// engine can re-establish it instead of silently dropping to timer pacing.
	subscribeRoomV2State?(
		onChange: (state: V2StateDoc) => void,
		onError?: (error: unknown) => void,
	): () => void;
	// Compare-and-set the pointer from expectedVersion to next.version, for the
	// version that brings a room into being and has no payload (0).
	commitV2Version?(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		expectedVersion: number,
	): Promise<boolean>;
	// Write version N's delta payload chunks and move the pointer to it, as ONE
	// transaction: all of it is in the room or none is. Chunk docs are IMMUTABLE
	// (their ids embed the version), and chunk 0 carries the chunkCount, so a
	// reader never needs out-of-band metadata. False means someone else won the
	// slot and nothing was written; the caller must catch up, never overwrite.
	// `lostTo` hears where the room was then, as the transaction read it.
	publishAndCommitV2Version?(
		next: {
			version: number;
			authorId: string;
			byName: string;
			at: number;
			action: string;
			inlineDelta?: string;
		},
		serialized: string,
		expectedVersion: number,
		lostTo?: (head: V2StateDoc | undefined) => void,
	): Promise<boolean>;
	fetchV2Delta?(version: number): Promise<
		| {
				serialized: string;
				authorId: string;
				action: string;
				at: number;
		  }
		| undefined
	>;
	// Whether a version the room has been at is gone from it, by the cloud's own
	// answer: they are kept for so long (common/syncRetention.ts).
	isV2DeltaGone?(version: number): Promise<boolean>;
	// The same read, around the SDK's channel rather than through it - for
	// rescuing a read stuck on that channel (see v2/restDelta.ts).
	fetchV2DeltaDirect?(
		version: number,
		signal?: AbortSignal,
	): Promise<
		| {
				serialized: string;
				authorId: string;
				action: string;
				at: number;
		  }
		| undefined
	>;
	// Checkpoint chunks land at generation-unique doc ids and the pointer
	// flips to them only at commit, so a reader can never see two publishes
	// spliced together.
	publishV2Checkpoint?(
		version: number,
		serialized: string,
		generation?: string,
	): Promise<number>;
	// Point the state doc at a published checkpoint (transactional merge that
	// never touches `version`).
	commitV2Checkpoint?(
		version: number,
		chunkCount: number,
		generation?: string,
	): Promise<boolean>;
	fetchV2Checkpoint?(
		version: number,
		chunkCount: number,
		generation?: string,
	): Promise<string | undefined>;
	deleteV2DeltasBefore?(version: number): Promise<number>;
	deleteEntriesBefore?(seqMs: number): Promise<number>;

	// Is the connection ACTUALLY live right now (not just "we have a transport
	// object")? Cheap on recent contact, else a real timed round-trip. The
	// sim/advance/transaction guard uses this to refuse to mutate when the app
	// only looks connected. `force` skips the recent-contact shortcut and always
	// does the real round-trip (used before a sim, where a stale "recent contact"
	// isn't proof the socket is live now). Optional; absent transport ⇒ treated as live.
	verifyConnection?(force?: boolean): Promise<boolean>;

	// Epoch ms of last confirmed live contact. Powers the header status dot (a
	// soft/passive signal; verifyConnection is the precise gate). Optional.
	getLastContactAt?(): number;

	// Upsert this room's registry doc (listable on the admin page) and stamp the
	// league fingerprint. Optional so the in-memory test transport can skip it.
	touchRoom?(leagueId?: string): Promise<void>;

	// Read this room's registry doc (its league fingerprint), if any. Optional so
	// the in-memory test transport can skip it.
	getRoomInfo?(): Promise<{ leagueId?: string } | undefined>;

	// Write the league at a glance (glance.ts) at its id outside the room,
	// unless the one there is in a newer format (`v`), or in this format from
	// later on (`pos`) - or, with onlyIfBehind, already at this place. (A
	// newer format goes over an older one wherever it stands: a place is one
	// format's.)
	// Resolves whether it wrote. Optional so the in-memory test transport can
	// skip it.
	publishGlance?(
		id: string,
		glance: { v: number; pos: number; json: string },
		onlyIfBehind?: boolean,
	): Promise<boolean>;
	// Where the glance there stands (a glance from before formats were
	// stamped is format 1), or undefined if there is none yet.
	glanceThere?(id: string): Promise<{ v: number; pos: number } | undefined>;
	// Its pictures: a PNG named by what it shows, put once beside it; the
	// address a reader loads it from (undefined where the project has no
	// storage). Optional likewise.
	glancePictureURL?(id: string, name: string): string | undefined;
	hasGlancePicture?(id: string, name: string): Promise<boolean>;
	publishGlancePicture?(
		id: string,
		name: string,
		png: ArrayBuffer,
	): Promise<void>;

	// Share / watch the simmer's auto-play schedule for the room. Optional so the
	// in-memory test transport can skip them.
	publishAutoPlay?(state: SyncedAutoPlay): Promise<void>;
	subscribeAutoPlay?(
		onChange: (state: SyncedAutoPlay | undefined) => void,
	): () => void;

	// Push-notification support. Optional so the in-memory test transport can
	// skip it. registerMember records this device's FCM token in the room;
	// publishNotification enqueues a push for the Cloud Function to fan out.
	// Partial so a device can refresh single fields (e.g. its current tid after
	// a team switch) without clobbering its stored FCM token.
	registerMember?(uid: string, member: Partial<SyncMember>): Promise<void>;
	// The room's member docs (uid, tid, sid), for pushes that are about each
	// member's own school.
	readMembers?(): Promise<
		{
			uid: string;
			tid?: unknown;
			sid?: unknown;
			// It takes notifications.
			phone?: boolean;
			holding?: boolean;
			// The team whose GM is on it, where it's holding.
			holdingTid?: unknown;
			// And the game it's in, while there's word of that.
			holdingGid?: unknown;
		}[]
	>;
	// This device is in the middle of a live game: hold its pushes till it
	// isn't (see liveHoldLease.ts) - `fresh`, a game known to be on right now.
	setLiveHold?(
		held: boolean,
		fresh?: boolean,
		tid?: number,
		gid?: number,
	): Promise<void>;
	// False: a push with the same onceId was already sent (by any device).
	publishNotification?(
		notification: SyncNotification & { authorId: string; authorName: string },
	): Promise<boolean>;
	// The ones waiting for a game to be over (see lateNotices.ts).
	parkNotice?(notice: LateNotice): Promise<void>;
	fetchNotices?(): Promise<LateNotice[]>;
	dropNotices?(ids: string[]): Promise<void>;

	// "Sim authority" (advance-authority) support. Optional so the in-memory test
	// transport can skip it. claimAuthority makes this device the sole holder;
	// subscribeAuthority watches who currently holds it (undefined until someone
	// claims), with onLost when the server isn't there to say so any more (until
	// it is told again). Returns an unsubscribe function.
	claimAuthority?(holderId: string, holderName: string): Promise<void>;
	subscribeAuthority?(
		onChange: (authority: Authority | undefined) => void,
		onError?: (error: unknown) => void,
		onLost?: () => void,
	): () => void;

	// For the league's own server (leagueServer.ts): an order to it, the answer
	// once there is one, and a call to wake it (false: it didn't come).
	sendOrder?(id: string, order: ServerOrder): Promise<SentOrder>;
	subscribeOrderAnswer?(
		sent: SentOrder,
		onAnswer: (answer: OrderAnswer) => void,
	): () => void;
	fetchOrderAnswer?(sent: SentOrder): Promise<OrderAnswer | undefined>;
	wakeServer?(url: string): Promise<boolean>;

	// Stamp/clear the sim authority's "actively advancing" lease on the shared
	// authority doc (see Authority.busyUntil). Pass 0 to clear.
	publishBusy?(
		busyUntil: number,
		position?: LeaguePosition,
		busyFor?: BusyStep,
		busyRun?: string,
	): Promise<void>;
	// When a run was last heard of, by the room's clock (ms), asked of the server.
	readRunBeat?(run: string): Promise<number | undefined>;

	// Draft ready-up support (see draftReady.ts). publishDraftReady merges THIS
	// device's ready entry onto the shared doc (null clears it); clearUids also
	// nulls the entries of the caller's own team's OTHER devices, so team-level
	// readiness follows the team's latest action from any of its devices;
	// subscribeDraftReady watches everyone's entries; claimDraftAdvance
	// atomically claims the right to sim one specific pick - it returns true for
	// exactly one caller per (draftKey, pick) per lease window, so two devices
	// can never both sim the same pick. Optional so the in-memory test transport
	// can skip them.
	publishDraftReady?(
		entry: DraftReadyEntry | null,
		clearUids?: string[],
	): Promise<void>;
	subscribeDraftReady?(
		onChange: (
			ready: Record<string, DraftReadyEntry | null> | undefined,
		) => void,
		onError?: (error: unknown) => void,
	): () => void;
	// The same entries read from the server, to catch a listener that has
	// stopped delivering without saying so.
	fetchDraftReady?(): Promise<
		Record<string, DraftReadyEntry | null> | undefined
	>;
	// `run` names the run of the app asking (instanceOwner.ts): the same run
	// asking again for the step it holds gets it back (advanceClaimPolicy.ts).
	// `goneRun`: an earlier run on this device, seen to be gone (runAlive.ts),
	// whose claim this run may take over at once.
	claimDraftAdvance?(
		draftKey: string,
		pick: number,
		leaseMs: number,
		run?: string,
		goneRun?: string,
	): Promise<boolean>;
	// The claim document as the server has it right now (claimBeat.ts: quiet
	// is only ever concluded from a server's answer).
	fetchDraftAdvance?(): Promise<AdvanceClaimDoc | undefined>;
	// What the page needs to beat this device's claim while its step runs
	// (stepBeat.ts): where the claim is, and the signed-in user's token,
	// good for at least `lastsMs` more.
	claimBeatTarget?(lastsMs?: number): Promise<ClaimBeatTarget | undefined>;
	// Why the last claimDraftAdvance returned false, when the transport can say.
	lastAdvanceClaimRejection?: string;
	// Marks the caller's claimed step finished (closing its crash-recovery
	// re-claim window; see advanceClaimPolicy.ts). Best-effort.
	completeDraftAdvance?(
		draftKey: string,
		pick: number,
		run?: string,
	): Promise<void>;
	// Hands the caller's claimed step back after it ran without moving the
	// world, so any device may take it at once. Best-effort.
	releaseDraftAdvance?(
		draftKey: string,
		pick: number,
		run?: string,
	): Promise<void>;
	// The claim document, live: who is running which step (stepClaim.ts).
	subscribeDraftAdvance?(
		onChange: (claim: AdvanceClaimDoc | undefined) => void,
		onError?: (error: unknown) => void,
	): () => void;

	// Schedule-day sim fence (see simDayClaimPolicy.ts). claimSimDay atomically
	// claims one slice of a schedule day (whole day or one live-simmed game) -
	// it is granted to exactly one caller per (season, day, games), ever, so
	// two devices can never both sim the same games and double-apply their
	// aggregates. Throws if the room didn't answer, as distinct from no.
	// Optional so the in-memory test transport can skip them.
	claimSimDay?(ask: SimDayRequest): Promise<SimDayAnswer>;
	// What the page needs to say this run is still here while it holds games of
	// the day or has the league marked busy (runBeat.ts), good for at least `lastsMs` more.
	runBeatTarget?(lastsMs?: number): Promise<RunBeatTarget | undefined>;
	// These games are simmed and their result is in the room: fenced for good.
	// Only the gids whose results the caller saw arrive - see
	// simDayClaimPolicy.ts for why a day-level mark wedged rooms. Best-effort.
	completeSimDay?(done: {
		stageKey: string;
		day: number;
		gids: number[];
		oldLeaseMs: number;
		run?: string;
	}): Promise<void>;
	// A claim handed back, its games not simmed after all. Best-effort.
	releaseSimDay?(claim: {
		stageKey: string;
		day: number;
		id: string;
		run?: string;
	}): Promise<void>;

	// Free-agency board support (see faBoard.ts). Each device publishes its
	// team's ranked free-agent list (null clears it); everyone subscribes but the
	// UI keeps boards blind until the day resolves. Same per-uid merge semantics
	// as publishDraftReady.
	publishFaBoard?(entry: FaBoardEntry | null): Promise<void>;
	subscribeFaBoard?(
		onChange: (boards: Record<string, FaBoardEntry | null> | undefined) => void,
	): () => void;
	// What the room has now, whatever the listener last heard.
	fetchFaBoards?(): Promise<Record<string, FaBoardEntry | null>>;

	// A team's own boards, in a league with a server of its own, which writes
	// them down where only that team's devices can read them (see ownBoards.ts).
	// onError: the listener is dead.
	subscribeOwnBoards?(
		tid: number,
		onChange: (boards: OwnBoards) => void,
		onError: () => void,
	): () => void;

	// Shared trivia scoreboard (see triviaScores.ts). Same per-client merge
	// semantics as the FA board, but each bucket is a LIST of recent results
	// rather than a single entry.
	publishTriviaScores?(entries: TriviaScoreEntry[]): Promise<void>;
	subscribeTriviaScores?(
		onChange: (
			scores: Record<string, TriviaScoreEntry[] | null> | undefined,
		) => void,
	): () => void;

	// Live-sim broadcast support (see LiveBroadcastMeta). Optional so the
	// in-memory test transport can skip it.
	//
	// publishLiveBroadcastData writes the immutable play-by-play payload (a
	// serialized string) split across as many docs as needed, and returns the
	// chunk count. publishLiveBroadcast merges the cursor/meta doc (holderId
	// stamped by the transport). subscribeLiveBroadcast watches that doc.
	// fetchLiveBroadcastData reassembles the payload string from its chunks (or
	// undefined if a chunk is missing). clearLiveBroadcast marks the broadcast
	// ended and removes the payload docs.
	// Live game chat. Many devices write concurrently, so messages merge into
	// ONE control doc keyed by message id - the same per-key merge the FA board
	// and draft ready-up use, which is what lets it pass the deployed
	// control-doc rule (holderId == the writer's own uid) with no rules change.
	publishLiveChatMessage?(message: LiveGameChatMessage): Promise<void>;
	subscribeLiveChat?(
		onChange: (messages: LiveGameChatMessage[]) => void,
	): () => void;
	// Wipe the doc when a new broadcast starts, so last game's chat cannot
	// bleed into this one. Broadcaster only.
	clearLiveChat?(): Promise<void>;

	// Who is watching which live game (see liveWatchers.ts). Each watching
	// device merges its own entry, keyed by its uid, onto one control doc (null
	// clears it); every device reads the doc while a game is live.
	publishLiveWatch?(entry: LiveWatchEntry | null): Promise<void>;
	subscribeLiveWatchers?(
		onChange: (entries: Record<string, LiveWatchEntry | null>) => void,
	): () => void;

	publishLiveBroadcast?(update: LiveBroadcastUpdate): Promise<void>;
	publishLiveBroadcastData?(gid: number, serialized: string): Promise<number>;
	subscribeLiveBroadcast?(
		onChange: (meta: LiveBroadcastMeta | undefined) => void,
	): () => void;
	fetchLiveBroadcastData?(chunkCount: number): Promise<string | undefined>;
	clearLiveBroadcast?(chunkCount: number): Promise<void>;

	// Several live games at once: one meta doc per game (control/liveGame_<gid>)
	// and its own payload chunks, so a league mate playing their game never
	// waits for a slot. subscribeLiveGames delivers every game live in the
	// room - these, plus one on the old shared doc from a device on an older
	// build (marked legacy; its payload comes from fetchLiveBroadcastData).
	publishLiveGame?(gid: number, update: LiveBroadcastUpdate): Promise<void>;
	publishLiveGameData?(gid: number, serialized: string): Promise<number>;
	subscribeLiveGames?(
		onChange: (metas: LiveBroadcastMeta[]) => void,
	): () => void;
	fetchLiveGameData?(
		gid: number,
		chunkCount: number,
	): Promise<string | undefined>;
	clearLiveGame?(gid: number, chunkCount: number): Promise<void>;
	// One live game's doc read from the server, never a cache (see
	// sweepLiveGames in connect.ts).
	fetchLiveGameFromServer?(gid: number): Promise<{
		meta: LiveBroadcastMeta | undefined;
		updatedAt: number | undefined;
	}>;

	// The games live by the league's clock (clockLive.ts), for whoever wants to
	// watch one: its play-by-play and box score as one string, put up once by
	// the device that simmed it and there till the game is over (`until`, by the
	// room's clock). clearOldClockGames takes down any whose game is over by
	// `now`, whoever put it up.
	publishClockGame?(
		gid: number,
		serialized: string,
		until: number,
	): Promise<void>;
	fetchClockGame?(gid: number): Promise<string | undefined>;
	clearOldClockGames?(now: number): Promise<void>;

	// Live lottery-reveal broadcast (see LotteryRevealMeta). Optional so the
	// in-memory test transport can skip it.
	publishLotteryReveal?(update: LotteryRevealUpdate): Promise<void>;
	subscribeLotteryReveal?(
		onChange: (meta: LotteryRevealMeta | undefined) => void,
	): () => void;
}

// One device watching live games: which it has on screen, the team it manages,
// and the room's time at the last beat (see liveWatchers.ts).
export type LiveWatchEntry = {
	gids: number[];
	tid: number;
	at: number;
};
