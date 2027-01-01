import {
	currentStepClaim,
	foreignStepClaim,
	stepClaimQuiet,
} from "../stepClaim.ts";
import { g, local, lock, logEvent, sim, toUI } from "../../../util/index.ts";
import { idb } from "../../../db/index.ts";
import { mergeOfferBoards } from "./offerBoardMerge.ts";
import { changeIdOf, outbox, pieceId } from "../outbox.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	NewerAppNeededError,
	serializeChangeset,
} from "../serialize.ts";
import {
	firstPart,
	packPiece,
	PART_LIMIT,
	PIECE_LIMITS,
	queuePieces,
	settingsLast,
	wireText,
	type PayloadPart,
	type PieceLimits,
	type QueuePiece,
} from "./payloadParts.ts";
import {
	AUTO_PUBLISH_CHECKPOINTS,
	buildRoomSnapshotPayload,
	validateRoomSnapshotPayload,
} from "../roomSnapshot.ts";
import { repairLeagueHistory } from "../historyRepair.ts";
import { checkLeagueIntegrity } from "../leagueIntegrity.ts";
import { checkApplyGuard } from "../applyGuard.ts";
import {
	claimRecoveryAttempt,
	clearRecoveryAttempt,
} from "../recoveryBreadcrumb.ts";
import { payloadLeagueId, readLocalLeagueId } from "../leagueIdentity.ts";
import { syncDebugLog } from "../debugLog.ts";
import { advanceLeaseMs } from "../advanceLease.ts";
import {
	beginCoalescedRefresh,
	endCoalescedRefresh,
	noticeLiveResults,
	refreshAfterApply,
	summarizeChangesetForRefresh,
	type CapturedChangeset,
	type Changeset,
	type SyncChange,
} from "../changeset.ts";
import { createLateNotices } from "../lateNotices.ts";
import type { MemberSchool, SyncNotification } from "../notifications.ts";
import type {
	Authority,
	ChangesetEntry,
	SyncMember,
	SyncTransport,
	V2StateDoc,
} from "../types.ts";
import {
	applyCheckpointV2,
	commitRun,
	dropPlayedScheduleRows,
	landedInRoom,
	openRun,
	stageVersion,
	type VersionRun,
	readAppliedVersion,
	readReplayThrough,
	layWaiting,
	reapplyOwnChangesLocally,
} from "./applyVersion.ts";
import {
	recordKey,
	rowBefore,
	type TurnedDown,
	turnedDownText,
} from "./moves.ts";
import { schoolTaken } from "../../collegeLevel/schoolTaken.ts";
import { landBetweenEdits, type QueueTurn } from "../editTurns.ts";
import { PatchMismatchError } from "../fieldPaths.ts";
import { catchUpPlan, REPLAY_THROUGH_KEY } from "./protocol.ts";
import { CATCH_UP_BEATS_KEPT, versionBeat } from "./catchUpBeats.ts";
import { REWIND_ACTION } from "../../../../common/leagueServer.ts";
import { roomNow } from "../../../../common/roomClock.ts";
import type { MpCatchUp, MpCatchUpBeat } from "../../../../common/types.ts";
import {
	isRosterSizesLabel,
	isSingleGameSimLabel,
	isTimelineAdvanceLabel,
} from "../actionLabels.ts";
import {
	type AdvanceClaimDoc,
	HOLDER_QUIET_MS,
} from "../advanceClaimPolicy.ts";
import { startRunBeat, stopRunBeat } from "../runBeat.ts";
import { createWakeClock, HEALTH_TICK_MS } from "../wakeClock.ts";
import { changeTracker } from "../../../db/changeTracker.ts";
import { league } from "../../index.ts";
import { syncRunId } from "../instanceOwner.ts";
import {
	awaitHold,
	beginHold,
	currentStepHold,
	endHold,
	type StepHold,
	type StepHoldResult,
} from "./stepHold.ts";
import {
	holdPublishForSim,
	resolveStaleAdvancePlan,
} from "../publishGuards.ts";

// ---------------------------------------------------------------------------
// ENGINE V2: the version chain, running.
//
// The v1 engine spends thousands of lines deciding which of two disagreeing
// databases is right. This engine cannot have that problem, because it never
// constructs the disagreement: it applies exactly the next version or nothing
// (applyVersion.ts), and EVERY published change - from any device - becomes
// the next version by compare-and-set on the room's single version pointer.
// The CAS is the entire concurrency story: two devices racing for N+1 means
// one wins and one re-reads; the pointer cannot fork. No device depends on
// any OTHER device being online to get its change into the cloud. Recovery
// from ANY distance is one code path: catchUpPlan says checkpoint-then-deltas
// or deltas, both bounded, both ordered, both atomic per step.
//
// Staleness has two different answers, on purpose (see actionLabels.ts):
// an ordinary edit whose base moved catches up and republishes - it is a
// whole-record statement of user intent. A TIMELINE ADVANCE whose base moved
// is discarded loudly and the device snaps back to the chain via checkpoint,
// because a sim day derived from a world the room has moved past is exactly
// the artifact that forked v1 leagues when it was merged late.
//
// It intentionally presents the same surface connect.ts and the coordination
// layer already consume (mapped exhaustively before this was written), so
// ready-up gates, the FA board, live watching, notifications and the rest run
// unchanged on top of it. Members that expose v1-only machinery (watermarks,
// batch rebuilding, log archaeology) are honest constants here - the
// machinery does not exist to report on.
// ---------------------------------------------------------------------------

// Publish a fresh checkpoint once the chain has grown this far past the last
// one.
//
// This was 25, on the reasoning that "checkpoints are cheap to take (same
// builder as v1, gzipped)". The premise was exactly backwards: it is the same
// builder as v1, and that builder is the most expensive thing in the entire
// sync layer - it reads EVERY store of the league into memory, JSON-stringifies
// the whole graph, and gzips the result. v1 pays that every 1200 log entries;
// at 25 versions v2 was paying it roughly fifty times more often, where a
// version is a single user action. On a phone with a deep league that is
// repeated hundred-megabyte allocation, and iOS kills the tab for it - which
// is precisely what "v2 crashes whenever I open a page" was.
//
// 300 still checkpoints far more often than v1 while making the rebuild a
// rare event. Nothing about recovery weakens: deltas older than the PREVIOUS
// checkpoint are the only ones pruned, so the chain always spans at least a
// full interval and a behind device still catches up on deltas alone.
const CHECKPOINT_EVERY_VERSIONS = 300;
// How far back Force full resync walks the room's versions again when the
// room has no checkpoint (replayRecentVersions): a sim session's worth.
const RECENT_REPLAY_VERSIONS = 30;

// And never even consider it more than this often. v1 has always had this
// throttle (SNAPSHOT_CHECK_MIN_MS); v2 shipped without one, so a burst of
// versions during an active session could trigger the full rebuild the moment
// the interval elapsed, mid-play. Checking is cheap, but the thing it gates is
// not, and there is no urgency to a checkpoint.
const CHECKPOINT_CHECK_MIN_MS = 5 * 60 * 1000;

// How long before the SAME checkpoint may be attempted again after a failed
// restore. Downloading and parsing an entire league is not something to retry
// on a five-second timer: when the failure is deterministic (a payload this
// build refuses), the retries never succeed and each one allocates the whole
// league, which is fatal on a phone long before it is useful anywhere.
const CHECKPOINT_RESTORE_RETRY_MS = 2 * 60 * 1000;

// Firestore's setDoc never REJECTS while offline - it buffers the write and
// resolves whenever the connection returns, which can be never for a
// backgrounded phone. Un-timed awaits on transport writes therefore hang the
// drain, and the drain is awaited by the user's action: an offline sim would
// freeze the Play button instead of fast-failing to "queued". Every publish
// attempt is timed; a timeout leaves the entry safely in the outbox for the
// next drain kick (immediately on the next action, every 5s from the health
// tick while anything is queued, every 30s from the catch-up timer).
const PUBLISH_ATTEMPT_TIMEOUT_MS = 20_000;

// How many times in a row an edit that loses the race for the next version
// goes for the one after.
const EDIT_TRIES = 10;

const teamName = (tid: number): string | undefined =>
	g.get("teamInfoCache")[tid]?.name;

// Catch-up reads are timed for the same reason publishes are: a read that
// hangs (network died mid-request) would wedge the single-flight catch-up
// chain, and every later catch-up waits behind it forever. Short enough that
// a wedged channel fails a couple of reads within seconds - which is what
// arms the network cycle below - instead of sitting on one hung read while
// the user watches nothing happen.
const CATCHUP_READ_TIMEOUT_MS = 8_000;
// How often the cloud is asked whether a version that can't be read is gone.
const ASK_IF_GONE_EVERY_MS = 30_000;

// Payloads at or under this many serialized characters ride inside the
// pointer document itself (Firestore's doc limit is 1 MB; this leaves lots of
// headroom). Covers roster moves, trades, signings - everything interactive.
const INLINE_DELTA_LIMIT = 150_000;

// The head probe runs every 5s health tick; its read must resolve or fail
// well within one tick so probes never pile up behind a hung one.
const HEAD_PROBE_TIMEOUT_MS = 4_000;
// How long nothing may be heard of where the room is before the cloud is
// asked: a listener can go quiet without a word, and a quiet room looks just
// the same. (A read each time, for as long as the league is open on a device:
// 120 an hour at most.)
const HEAD_ASK_MS = 30_000;
// Asked for sooner (the app is back in front), it isn't asked again this soon.
const HEAD_FRESH_MS = 2_000;

// How long a successful readiness probe counts for. Long enough that a burst
// of edits does not pay for a round trip each, short enough that a connection
// which died quietly stops being vouched for within a few interactions.
const READY_TTL_MS = 60_000;

// How long to wait before the next catch-up pass, indexed by how many passes
// have failed in a row. The first retry is immediate - a single blip should
// not cost the user a wait - and it climbs from there. Any delta that actually
// applies resets the streak, so a long healthy walk never backs off.
const CATCHUP_BACKOFF_MS = [0, 1_000, 3_000, 8_000, 15_000, 30_000];

// How long the walk waits on a delta read before fetching the same document
// around the SDK's channel (see restDelta.ts). Every field stall is one read
// that never came back while the ones around it took well under a second; a
// read still out after this long is far more likely stuck than slow.
const READ_RESCUE_AFTER_MS = 3_000;

// Once a read has needed the rescue, the next one gets it after this instead:
// the channel has just shown it is not delivering.
const READ_RESCUE_SUSPECT_MS = 1_000;

// How long a rescue already under way may keep going once the SDK read it
// races has failed, counted from the rescue's own start. Field capture: the
// same delta's rescue was cut off 5s in, four passes running, by the SDK
// read's timeout - the one that was allowed to finish landed it 4.5s in.
const RESCUE_MAX_MS = 12_000;

// A rescue that came back within this proves the network itself is quick, so
// a channel that still had not delivered is the one at fault. A slower one
// means the link is just slow, and tearing the channel down cannot fix that:
// in the same capture every cycle after a rescue cost ~5s before the next
// read got through.
const READ_RESCUE_QUICK_MS = 2_500;

// A read back within this (from when it was sent) means the link is quick
// again, and the walk goes back to its full read-ahead.
const FAST_READ_MS = 1_500;
// A catch-up's run of versions written together (applyVersion.ts) holds at
// most this many versions, and stops taking more past this many records in:
// a run is held in memory until it is written.
const RUN_MAX_VERSIONS = 20;
const RUN_MAX_RECORDS = 15_000;

// After tearing the Firestore connection down and back up, give it a moment to
// re-establish before reading through it. Reading immediately is how a cycle
// turned into "client is offline" on the very next request.
const NETWORK_CYCLE_SETTLE_MS = 2_000;

// The longest a remedy may take before the engine stops waiting on it. A cycle
// is two steps on the SDK's one-at-a-time queue plus a short gap (the
// transport times each step at 3s), so a healthy one is well inside this.
// Anything longer is a client whose queue is jammed: the remedy itself is
// stuck in the same line, and every caller awaiting it (the probe, a catch-up
// pass) was stuck with it.
const NETWORK_REMEDY_TIMEOUT_MS = 8_000;

// See readMemberSchools.
const MEMBERS_WAIT_MS = 2_000;

type QueueTurnHere = Pick<QueueTurn, "takeBack"> & {
	onQueued: () => void;
	// A GM made it, and is told how it went.
	asked?: boolean;
};

const withTimeout = <T>(promise: Promise<T>, ms: number): Promise<T> =>
	new Promise((resolve, reject) => {
		const id = setTimeout(
			() => reject(new Error(`Timed out after ${ms}ms`)),
			ms,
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

const decodeDelta = async (serialized: string): Promise<Changeset> =>
	deserializeChangeset(await decompressSerialized(serialized)) as Changeset;

// How long a sim's "busy" stamp holds followers' publishes if it is never
// cleared (longer with the smart CPU: advanceLease.ts), and how many times a
// clear is tried.
const BUSY_LEASE_MS = 3 * 60 * 1000;
// How often whoever is simming is asked after (watchBusyMark).
const BUSY_ASK_MS = 20_000;
const BUSY_CLEAR_TRIES = 4;
// How long renewing it before a step of an advance may take: past this the
// step runs anyway, on the lease already stamped.
const BUSY_HOLD_TIMEOUT_MS = 10_000;

// Node keeps the test process alive on a pending timer; browsers have no unref.
const unrefTimer = (timer: ReturnType<typeof setTimeout> | undefined) => {
	const nodeTimer = timer as unknown as { unref?: () => void } | undefined;
	if (typeof nodeTimer?.unref === "function") {
		nodeTimer.unref();
	}
};

// The step a busy mark names is no longer being run by the device that
// stamped it: its claim was taken over (another device, or another run), or
// its holder's beat has gone quiet (claimBeat.ts).
export const busyStepGone = (
	busyFor: { draftKey: string; pick: number; run: string },
	holderId: string,
	claim: AdvanceClaimDoc | undefined,
	quiet: () => boolean = stepClaimQuiet,
): boolean => {
	if (!claim || claim.completed || claim.released) {
		return false;
	}
	if (claim.holderId !== holderId || claim.holderRun !== busyFor.run) {
		return true;
	}
	return (
		claim.draftKey === busyFor.draftKey &&
		claim.pick === busyFor.pick &&
		quiet()
	);
};

const makeId = (): string =>
	typeof crypto !== "undefined" && crypto.randomUUID
		? crypto.randomUUID()
		: `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;

// A change's queue entries, one for each piece it is cut into, in the order
// they go up. The last piece of its results keeps the change's own id: what
// the change announces goes out when they are all in the room, whether or not
// its replays are yet.
const pieceEntries = (
	entry: Omit<ChangesetEntry, "seq">,
	pieces: QueuePiece[],
): Omit<ChangesetEntry, "seq">[] => {
	const lastResults = Math.max(
		0,
		pieces.filter((piece) => !piece.keepsakes).length - 1,
	);
	// (Each with its own records as they were.)
	const own = <T>(rows: Record<string, T>, changes: SyncChange[]) =>
		Object.fromEntries(
			changes
				.map((change) => recordKey(change.store, change.id))
				.filter((k) => Object.hasOwn(rows, k))
				.map((k) => [k, rows[k]!]),
		);
	const { before, undo, was } = entry;
	return pieces.map(({ changes }, i) => ({
		...entry,
		id: i === lastResults ? entry.id : pieceId(entry.id, i),
		changeset: { changes },
		...(before && pieces.length > 1 ? { before: own(before, changes) } : {}),
		...(undo && pieces.length > 1 ? { undo: own(undo, changes) } : {}),
		...(was && pieces.length > 1 ? { was: own(was, changes) } : {}),
		cut: true,
		...(entry.continues || i > 0 ? { continues: true } : {}),
	}));
};

const GONE_WITH_STEP =
	"The league moved on before this got there, so it didn't go through. Try it again.";

export class SyncEngineV2 {
	readonly transport: SyncTransport;
	localName = "You";

	private code: string | undefined;
	private stopped = false;

	private authority: Authority | undefined;
	private authorityUnsubscribe: (() => void) | undefined;
	private stateUnsubscribe: (() => void) | undefined;

	// Mirrors. The durable truth for `applied` is the marker in the league DB;
	// this mirror only spares reads and is re-read before every decision that
	// matters.
	private roomVersion = 0;
	private roomState: V2StateDoc | undefined;
	private appliedMirror = 0;
	// The newest version of ours the room took while nothing could be saved here
	// (savesWait in db/Cache.ts): in memory, and the database's marker is still
	// behind it (saveTaken). An app closed now gets it from the room again.
	private takenUnsaved = 0;

	private catchUpChain: Promise<boolean> = Promise.resolve(true);
	private catchingUp = false;
	private drainChain: Promise<boolean> = Promise.resolve(true);
	private draining = false;
	// How many changes have been queued: a run opened before one was doesn't
	// know of it (commitStaged).
	private queued = 0;
	// The moves whose call is still waiting to hear how they went, and what to
	// tell those that the room got ahead of (v2/moves.ts).
	private movesAwaited = new Set<string>();
	// And what GMs did while a step ran here, which goes the step's way.
	private askedInHold = new Set<string>();
	private movesTurnedDown = new Map<string, string>();

	// Set while this device is deliberately sitting on queued changes because
	// the room is mid-sim. Nothing is wrong; the caller uses it to say so rather
	// than reporting a connection problem.
	private heldForSim = false;
	private saidHeld: string | undefined;
	// This device stamped the room busy and has not cleared it yet; and a
	// count of marks and clears, so a retried clear knows it is stale.
	private busyMarked = false;
	// The mark whose holder has gone quiet, and the one being watched
	// (watchBusyMark).
	private markOfGone: string | undefined;
	private markSeen: { key: string; at: number; askedAt: number } | undefined;
	private busyClears = 0;
	// When the stamp this device last wrote runs out, and how many advances
	// are under way here (an API call and the multi-day sim it starts, which
	// runs on after the call returns): the room is cleared when the last ends.
	private busyStampedUntil = 0;
	// The step the last stamp named ("" for none; see holdRoomBusy).
	private busyForWritten = "";
	private advances = 0;
	// The room held after an advance until its queued upload lands (see
	// clearRoomBusyOnceUploaded).
	private busyUntilUploaded = false;

	// Readiness is a LEASE, not a latch. It used to be a one-way boolean: the
	// first successful ping set it true and nothing ever set it back, so
	// ensureReady short-circuited forever and "Cloud sync is not ready" could
	// never fire again however dead the connection got - on the very guard that
	// gates every sim. Now it expires, and a dead listener revokes it outright.
	private readyUntil = 0;
	private readyProbe: Promise<void> | undefined;
	private lastReportedReady = false;

	// Set when a stale timeline advance was discarded: the local database
	// contains a mutation the chain will never carry, so the next catch-up must
	// rebuild from the checkpoint instead of trusting the delta walk alone.
	private mustRecoverFromCheckpoint = false;
	// See mendMisfit: the version the room's last ones were last laid again
	// for, and the one up to which they are laid as far as they fit.
	private walkedBackFor = -Infinity;
	private whatFitsThrough: number | undefined;
	// Dropping a turned-down step and reading the league back (stepHold.ts).
	private revertingStep = false;
	// What earlier starts of the game left queued has been dealt with
	// (settleEarlierRuns).
	private earlierRunsSettled = false;
	// The step hold's catch-ups put off, logged once a hold.
	private catchUpHeldFor: string | undefined;

	// Wedge detection (see probeHead / doCatchUp): a single-flight guard for
	// the probe, per-path consecutive-failure counts, and a throttle on the
	// network-cycle remedy. The counts are SEPARATE on purpose: a wedge can
	// hang the delta reads while the tiny pointer read still succeeds, so a
	// probe success must not absolve a string of catch-up failures.
	private probing = false;
	private probeFailureStreak = 0;
	private catchupFailureStreak = 0;
	// Whether the most recent catch-up failure was a timed-out read - the wedge
	// signature. Carried as its own flag instead of double-counting the streak
	// (which is what used to happen): the streak feeds the backoff ladder, and
	// inflating it to fire the cycle sooner also raced the ladder to its 15s
	// rung after two timeouts - lengthening exactly the stalls it meant to cut.
	private lastCatchupFailureWasTimeout = false;
	// A version in a format this build can't read (serialize.ts SYNC_FORMAT):
	// nothing more is read or applied until the page loads the new build.
	private needsNewerApp: number | undefined;
	// The version this device needs next is gone from the room: they are kept
	// for so long (common/syncRetention.ts), and it was away for longer. Nothing
	// brings it up to date any more but the league's copy (roomKeeper.ts), so
	// it stops trying.
	private versionGone: number | undefined;
	private askedIfGoneAt = 0;
	private onVersionGone: (() => void) | undefined;
	// The step (delta@N / state) the last failure died on, and how many times in
	// a row it has died there. The SAME read failing twice is ~16s of proof the
	// channel is wedged rather than blipping, which is what earns the faster
	// cycle below.
	private lastFailedCatchupStep: string | undefined;
	private sameStepFailureCount = 0;
	// The self-retry armed after a failed pass. Without it, the next attempt
	// waited on an external trigger - a pointer push riding the SAME wedged
	// channel that just failed, which is how a field capture showed 18 seconds
	// of dead air on a delta the next pass applied in 130ms.
	private catchupRetryTimer: ReturnType<typeof setTimeout> | undefined;
	private lastNetworkCycleAt = 0;
	// No read goes out before this: set while a cycle is under way and for the
	// settle after it. Field capture: a cycle at :37.1 rebuilt the listener,
	// whose first delivery started a pass at once - a second ago the channel
	// had been torn down - and that read hung for the full 8s too. The settle
	// timer's own pass, two seconds later, is the one meant to go through.
	private readsResumeAt = 0;
	// (A field so tests can shorten it, like the rescue timings below.)
	private remedyTimeoutMs = NETWORK_REMEDY_TIMEOUT_MS;
	private readRescueAfterMs = READ_RESCUE_AFTER_MS;
	private readRescueQuickMs = READ_RESCUE_QUICK_MS;
	// The last delta read came around the channel instead of through it.
	private lastReadRescued = false;
	// Reads are coming back slowly: the walk keeps one read ahead instead of
	// four, so the read it is waiting on is not sharing a slow link with the
	// ones after it.
	private slowReads = false;
	// When a remote delta last APPLIED. Only a delta counts - the head probe's
	// pointer read succeeding is exactly the thing a wedge lets through - so this
	// is the one signal that the channel was genuinely alive at that moment.
	private lastRemoteApplyAt = 0;

	// Remedies applied to the CURRENT wedge. Reset the moment anything gets
	// through, so the ladder starts at the cheap rung for the next one.
	private wedgeRemedyCount = 0;
	// The WRITE half of a wedge: readiness pings (one tiny write, see
	// ensureReady) going unanswered in a row, and the remedies tried on it so
	// far. Reads can carry on through a channel whose writes are stuck - the
	// head probe passing every tick - so the read side's counts above never
	// see it, and the dot sat red (nothing this device did reaching the room,
	// a live game's heartbeats included) until the page was reloaded.
	private readyPingFailures = 0;
	private readyRemedyCount = 0;
	private lastCatchupFailureAt = 0;
	// The catch-up step already reported to the user via a persistent notice,
	// so repeated failures at the same step nag exactly once.
	private notifiedFailingStep: string | undefined;
	private publishingCheckpoint = false;
	private checkpointVettedForSession = false;
	// Last time the checkpoint decision was even considered (see
	// CHECKPOINT_CHECK_MIN_MS). Starts at 0 so the first look happens promptly
	// - a room with no checkpoint at all has no recovery until one exists.
	private lastCheckpointCheckAt = 0;
	// The last checkpoint restore this device attempted, so a restore that
	// fails for a reason that will not change (a payload it refuses) cannot be
	// retried in a tight loop - see CHECKPOINT_RESTORE_RETRY_MS.
	private lastCheckpointAttempt: { key: string; at: number } | undefined;
	// Bumped every time a checkpoint actually lands. Comparing the version
	// numbers cannot answer "did the restore happen": a device asking for a
	// forced restore is typically ALREADY at the checkpoint's version - that is
	// the whole complaint - so the numbers look identical either way.
	private checkpointRestores = 0;

	// Whether the UI is currently showing the catch-up indicator for this
	// engine, so it is only ever cleared when it was shown (no flicker on the
	// ordinary one-version live applies).
	private catchUpPillShown = false;
	// What the catch-up has applied lately, for the indicator to flash
	// (catchUpBeats.ts), and the count they go by.
	private catchUpBeats: MpCatchUpBeat[] = [];
	private catchUpBeatSeq = 0;
	// The applied version this catch-up began from.
	private catchUpFrom = 0;

	// Whether each live listener is currently believed to be alive. A Firestore
	// listener is TERMINAL once its error callback fires, so "subscribed" and
	// "working" are different questions and readiness depends on the second.
	private stateListenerHealthy = false;
	private authorityListenerHealthy = false;
	private authorityRestartTimer: ReturnType<typeof setTimeout> | undefined;

	// Whether the authority doc has been delivered at least once since the
	// listener was (re)established. See claimAuthorityIfVacant.
	private authorityLoaded = false;
	// When the server was last asked for it, and when this device last came back
	// from sleep (a phone with its screen off hears nothing).
	private authorityAskedAt = 0;
	private awake = createWakeClock(HEALTH_TICK_MS);

	private authorityLoadedWaiters: (() => void)[] = [];

	// When the state listener last actually delivered. Distinct from the room's
	// own `at` stamp, which is when the version was WRITTEN: an idle room and a
	// dead listener produce the same stale `at`, and telling those two apart is
	// the entire point of the field on the debug capture.
	private lastStateDeliveryAt = 0;
	// When where the room is was last known for sure: its listener heard, the
	// cloud asked, or a version put there or turned down.
	private headKnownAt = 0;
	// Times in a row the cloud was past what the listener had said.
	private listenerMisses = 0;

	// The last few versions this device applied or published, for the sync
	// page's activity list and the debug capture. v2 has no readable log to
	// page back through the way v1 does - deltas are pruned behind the
	// checkpoint - so the honest answer is what this session has seen, kept in
	// memory and costing nothing.
	private recentVersions: ChangesetEntry[] = [];
	private static RECENT_VERSIONS_LIMIT = 60;

	private memoryQueue: Omit<ChangesetEntry, "seq">[] = [];
	private memoryNotifications = new Map<string, SyncNotification[]>();

	// How often each waiting entry has been rewritten where it waits (Infinity:
	// off the queue), and how often it had been when a copy of it was read. A
	// copy that is still current is not read again.
	private rewrites = new Map<string, number>();
	private readAt = new WeakMap<object, number>();
	// Payloads made ahead of their turn, and the entry read ahead of its.
	private packed = new Map<
		string,
		{ rewrites: number; payload: Promise<string | undefined> }
	>();
	private nextUp:
		| {
				id: string;
				read: Promise<Omit<ChangesetEntry, "seq"> | undefined>;
		  }
		| undefined;

	private onAuthorityChange: ((a: Authority | undefined) => void) | undefined;
	private onReadyChange: ((ready: boolean) => void) | undefined;
	private onRemoteApplied:
		| ((changeset: Changeset | "checkpoint") => void)
		| undefined;
	private onPendingChange: ((count: number) => void) | undefined;
	private onUploadComplete: (() => void) | undefined;
	// Fired while a drain is actually pushing entries to the cloud, so the
	// header can show it happening. Nothing else in the app can tell the user
	// "your sim is going up right now, keep the app open".
	private onUploadingChange:
		| ((progress: { done: number; total: number } | undefined) => void)
		| undefined;
	private onCatchUpProgress:
		| ((progress: MpCatchUp | undefined) => void)
		| undefined;
	private publishTimeoutMs: number;
	private partLimit: number;
	private pieceLimits: PieceLimits;
	private isLiveInRoom: (gids: readonly number[]) => boolean;
	private isPlayingLive: () => boolean;
	private onNotification:
		| ((notification: SyncNotification) => (sent: boolean) => void)
		| undefined;
	private beforePublish:
		| ((entry: Omit<ChangesetEntry, "seq">) => Promise<"publish" | "wait">)
		| undefined;
	private onSimTakenBack:
		| ((sim: { gids: number[]; advance: boolean }) => void)
		| undefined;

	constructor(
		transport: SyncTransport,
		options: {
			// Accepted and ignored: connect decides whether to claim authority and
			// calls claimAuthority() itself. Keeping it as engine state was how
			// "am I the simmer?" got two answers that could disagree.
			isHost?: boolean;
			code?: string;
			onAuthorityChange?: (a: Authority | undefined) => void;
			onReadyChange?: (ready: boolean) => void;
			onPendingChange?: (count: number) => void;
			onUploadComplete?: () => void;
			onUploadingChange?: (
				progress: { done: number; total: number } | undefined,
			) => void;
			// Shown while this device is visibly behind the room and working on
			// it (a big walk, or fetches that are failing and retrying) - never
			// for the ordinary one-version live apply.
			onCatchUpProgress?: (progress: MpCatchUp | undefined) => void;
			// After a league mate's change (or a full restore) landed here and
			// the screens were refreshed.
			onRemoteApplied?: (changeset: Changeset | "checkpoint") => void;
			// Asked before an entry is published. Somebody else may be playing the
			// same game right now (see revalidateQueuedSingleGame in
			// simDayFence.ts): "wait" leaves it queued for the next kick. (One the
			// room has played already is taken back as that version lands:
			// v2/moves.ts.)
			beforePublish?: (
				entry: Omit<ChangesetEntry, "seq">,
			) => Promise<"publish" | "wait">;
			// Games simmed here that were taken back (v2/moves.ts).
			onSimTakenBack?: (sim: { gids: number[]; advance: boolean }) => void;
			// News on its way to the room. What comes back is told whether this
			// device was the one to send it (another can have been first).
			onNotification?: (
				notification: SyncNotification,
			) => (sent: boolean) => void;
			// Whether any of these games is being played live on somebody's
			// screen, here or in the room; and whether this device is in the
			// middle of one.
			isLiveInRoom?: (gids: readonly number[]) => boolean;
			isPlayingLive?: () => boolean;
			// Test hook: shrink the publish-attempt timeout.
			publishTimeoutMs?: number;
			// Test hooks: shrink the most one version carries, and one queued
			// piece (payloadParts.ts).
			partLimit?: number;
			pieceLimits?: PieceLimits;
		} = {},
	) {
		this.transport = transport;
		this.code = options.code;
		this.onAuthorityChange = options.onAuthorityChange;
		this.onReadyChange = options.onReadyChange;
		this.onPendingChange = options.onPendingChange;
		this.onUploadComplete = options.onUploadComplete;
		this.onUploadingChange = options.onUploadingChange;
		this.onCatchUpProgress = options.onCatchUpProgress;
		this.onRemoteApplied = options.onRemoteApplied;
		this.beforePublish = options.beforePublish;
		this.onSimTakenBack = options.onSimTakenBack;
		this.onNotification = options.onNotification;
		this.isLiveInRoom = options.isLiveInRoom ?? (() => false);
		this.isPlayingLive = options.isPlayingLive ?? (() => false);
		this.publishTimeoutMs =
			options.publishTimeoutMs ?? PUBLISH_ATTEMPT_TIMEOUT_MS;
		this.partLimit = options.partLimit ?? PART_LIMIT;
		this.pieceLimits = options.pieceLimits ?? PIECE_LIMITS;
	}

	get clientId(): string {
		return this.transport.clientId;
	}

	// ---- Lifecycle ---------------------------------------------------------

	start() {
		this.subscribeAuthority();
		this.subscribeState();
	}

	// The authority listener, with the same self-healing the state listener has
	// had all along. It shipped without an error handler, and a Firestore
	// listener is terminal once it errors - so one network blip left the device
	// permanently showing whoever was simming at that moment, with isRoomBusy()
	// frozen at whatever it last saw. Nothing here is allowed to be permanent.
	private subscribeAuthority() {
		this.authorityUnsubscribe?.();
		// (What was heard over the connection before this one is out of date.)
		this.authorityLoaded = false;
		this.authorityAskedAt = Date.now();
		this.authorityUnsubscribe = this.transport.subscribeAuthority?.(
			(authority) => {
				this.authorityListenerHealthy = true;
				this.authority = authority;
				// The FIRST delivery is what separates "the room has no holder" from
				// "we haven't been told yet" - and those must never be confused,
				// because one of them is a licence to claim.
				this.authorityLoaded = true;
				for (const waiter of this.authorityLoadedWaiters.splice(0)) {
					waiter();
				}
				if (
					authority?.holderId === this.clientId &&
					(authority.busyUntil ?? 0) > roomNow() &&
					// (This run's own can be a sim that goes on while the connection
					// is made again, by another engine than this one.)
					authority.busyRun !== syncRunId()
				) {
					void this.clearMarkLeftBehind();
				}
				this.onAuthorityChange?.(authority);
			},
			(error) => {
				if (this.stopped) {
					return;
				}
				// Report "nobody is simming" rather than a name we can no longer
				// vouch for: a stale holder is what makes another device believe
				// the room is busy and refuse to sim.
				this.authorityListenerHealthy = false;
				this.authority = undefined;
				// Not "the room is empty" - "we can no longer see the room". Anyone
				// waiting to find out must not read this silence as a vacancy.
				this.authorityLoaded = false;
				this.markNotReady();
				this.authorityUnsubscribe?.();
				this.authorityUnsubscribe = undefined;
				this.onAuthorityChange?.(undefined);
				syncDebugLog("v2:authority-listener-died", { error: String(error) });
				if (this.authorityRestartTimer !== undefined) {
					clearTimeout(this.authorityRestartTimer);
				}
				this.authorityRestartTimer = setTimeout(() => {
					this.authorityRestartTimer = undefined;
					if (!this.stopped) {
						syncDebugLog("v2:authority-listener-restarted", {});
						this.subscribeAuthority();
					}
				}, 5000);
				const nodeTimer = this.authorityRestartTimer as unknown as {
					unref?: () => void;
				};
				if (typeof nodeTimer?.unref === "function") {
					nodeTimer.unref();
				}
			},
			() => {
				// Without a connection: what was heard last is kept, but it isn't
				// known to be so any more.
				this.authorityLoaded = false;
			},
		);
		if (this.authorityUnsubscribe !== undefined) {
			this.authorityListenerHealthy = true;
		} else {
			// No authority support on this transport (tests, stubs). Absent is not
			// broken - don't hold readiness hostage to a listener that was never
			// going to exist.
			this.authorityListenerHealthy = true;
		}
	}

	// The live pointer listener, with self-healing: a listener that errors is
	// re-established after a short pause instead of dying silently. (A silently
	// dead listener demotes the device to timer-paced catch-up - the "every
	// change takes 30 seconds" field bug.) probeHead() is the belt to this
	// suspender: it detects a listener that stopped delivering WITHOUT erroring.
	private subscribeState() {
		this.stateUnsubscribe?.();
		this.stateUnsubscribe = this.transport.subscribeRoomV2State?.(
			(state) => {
				this.stateListenerHealthy = true;
				this.lastStateDeliveryAt = Date.now();
				this.headKnownAt = Date.now();
				this.roomState = state;
				if (state.version > this.roomVersion) {
					this.roomVersion = state.version;
				}
				if (state.version > this.appliedMirror) {
					// Pass the freshly-delivered state as a hint: for a small edit
					// the payload rides inside it, so the apply needs ZERO further
					// reads - it lands even when the read path is wedged.
					void this.catchUp(state);
				}
			},
			() => {
				if (this.stopped) {
					return;
				}
				this.stateListenerHealthy = false;
				this.markNotReady();
				const timer = setTimeout(() => {
					if (!this.stopped) {
						syncDebugLog("v2:state-listener-restarted", {});
						this.subscribeState();
					}
				}, 5000);
				const nodeTimer = timer as unknown as { unref?: () => void };
				if (typeof nodeTimer?.unref === "function") {
					nodeTimer.unref();
				}
			},
		);
		// A transport with no state listener at all (tests, stubs) is not a broken
		// one - the head probe is the fallback and readiness still holds.
		this.stateListenerHealthy = true;
	}

	// The cloud's own answer to where the room is.
	private async askHead(timeoutMs: number): Promise<V2StateDoc | undefined> {
		const state = await withTimeout(
			this.transport.fetchRoomV2State!(),
			timeoutMs,
		);
		this.headKnownAt = Date.now();
		return state;
	}

	// Is the room past us? Runs from the 5s health tick, and when the app is
	// back in front (`woke`). This is what bounds staleness when the live
	// listener is dead without knowing it (iOS killing the stream in the
	// background, a quietly-terminated onSnapshot).
	//
	// With nothing heard for HEAD_ASK_MS, or just back, the cloud is asked. The
	// other ticks go by the listener's view, which costs no read and still
	// fails when the client knows it is offline - but it is the listener's own,
	// and would "confirm" exactly the staleness the asking is there to catch.
	// Two failures in a row mean the SDK's backend channel is wedged -
	// listeners quiet, server reads hanging, Safari's specialty - and the cure
	// is cycling the connection and rebuilding the listener on the fresh
	// channel.
	async probeHead(woke = false): Promise<void> {
		this.awake.tick();
		// Skipping during a catch-up walk is free: the walk reads this same
		// state doc every round (with its own timeout + failure streak), so a
		// probe on top would be a second copy of the read it exists to bound.
		if (
			this.stopped ||
			!this.transport.fetchRoomV2State ||
			this.probing ||
			this.catchingUp ||
			this.settling()
		) {
			return;
		}
		this.probing = true;
		const ask =
			Date.now() - this.headKnownAt >= (woke ? HEAD_FRESH_MS : HEAD_ASK_MS);
		try {
			const state = ask
				? await this.askHead(HEAD_PROBE_TIMEOUT_MS)
				: await withTimeout(
						this.transport.fetchRoomV2State({ listened: true }),
						HEAD_PROBE_TIMEOUT_MS,
					);
			this.probeFailureStreak = 0;
			if (!state) {
				return;
			}
			// The listener should have delivered this version. If it has existed
			// for a while (age, not just a race with a fresh commit), the
			// listener has stopped delivering - rebuild it, and the connection
			// under it if that wasn't enough.
			const missed =
				state.version > this.roomVersion && roomNow() - state.at > 10_000;
			if (missed) {
				this.listenerMisses += 1;
				syncDebugLog("v2:listener-missed", {
					listenerVersion: this.roomVersion,
					serverVersion: state.version,
					times: this.listenerMisses,
				});
				this.subscribeState();
			} else if (ask) {
				this.listenerMisses = 0;
			}
			if (this.listenerMisses < 2) {
				this.wedgeRemedyCount = 0;
			}
			// (Not one from before what is known since.)
			if (state.version >= this.roomVersion) {
				this.roomVersion = state.version;
				this.roomState = state;
			}
			if (missed && this.listenerMisses >= 2) {
				this.probeFailureStreak = this.listenerMisses;
				if (await this.maybeCycleNetwork("probe")) {
					return;
				}
			}
			if (state.version > this.appliedMirror) {
				void this.catchUp(state);
			}
		} catch {
			this.probeFailureStreak += 1;
			await this.maybeCycleNetwork("probe");
		} finally {
			this.probing = false;
		}
	}

	// The wedged-channel remedy, fired when either failure streak says the
	// connection is lying about being alive: clear it, put fresh listeners on
	// the rebuilt channel, and catch up.
	//
	// ESCALATING, because cycling alone demonstrably does not always work. Field
	// capture: two cycles across ninety seconds changed nothing, and the version
	// landed the moment the user turned their radio off and on. disableNetwork /
	// enableNetwork only asks the SAME client to go offline and back, and it can
	// come back up on the same dead stream; turning the radio off destroys it.
	// So the second attempt on a wedge throws the client away instead - the
	// nearest thing to closing and reopening the app that does not lose the
	// session.
	private hardRestartFn(): (() => Promise<void>) | undefined {
		const fn = this.transport.hardRestart;
		return fn ? () => fn.call(this.transport) : undefined;
	}

	// Returns whether a remedy (cycle or hard restart) actually ran, so the
	// caller knows whether a follow-up catch-up is already scheduled.
	private async maybeCycleNetwork(
		source: "probe" | "catchup" | "ready",
	): Promise<boolean> {
		if (
			this.stopped ||
			(!this.transport.cycleNetwork && !this.transport.hardRestart)
		) {
			return false;
		}
		// Never yank the connection out from under a catch-up that is running.
		// disableNetwork fails every read in flight, so a probe-triggered cycle
		// landing mid-walk turned a working pass into "client is offline" and
		// cost the device its place. The catchup source is exempt: it calls this
		// from its own catch block, where the pass is already over.
		if ((source === "probe" || source === "ready") && this.catchingUp) {
			return false;
		}
		// (Nor from under an upload, which recovers through its own retries.)
		if (source === "ready" && this.draining) {
			return false;
		}
		// One timed-out read is the wedge signature and qualifies on its own
		// (this is what the old streak double-counting was for); anything else
		// needs two failures before the connection is presumed guilty.
		const eligible =
			Math.max(this.probeFailureStreak, this.catchupFailureStreak) >= 2 ||
			(source === "catchup" && this.lastCatchupFailureWasTimeout) ||
			(source === "ready" && this.readyPingFailures >= 2);
		// The 30s spacing exists so a dead network cannot be cycle-stormed into
		// the SDK's "client is offline" death spiral. But the SAME read failing
		// twice is ~16 seconds of proof this is a wedge, not a blip - and every
		// field capture shows a cycle curing a wedge in ~2s while a throttled one
		// costs 5-30s of dead waiting. A wedge earns a shorter leash; the 10s
		// floor still bounds the worst-case cycle rate on a genuinely dead
		// network, where each attempt already costs 8s of timeout + backoff.
		//
		// The 30s gap is also measured from the PREVIOUS wedge's remedy. Field
		// capture: a hard restart at :59, seven deltas applied at :06-:09, a new
		// wedge at :15 - throttled, because the last cycle was "only" 15s ago,
		// so it cost a second 8s timeout before the cycle that cured it in 3s.
		// A delta applying after a remedy is proof that remedy worked and this
		// wedge is a new one; it gets the same 10s leash, not the previous
		// wedge's cool-down. And when what failed is a timed-out catch-up read,
		// the leash is only the read timeout: that read already sat that long,
		// so cycles still come no closer than that. Field capture: cycle at
		// :23.9, twenty-seven deltas applied, a new wedge timed out at :33.8 -
		// inside the 10s floor by 0.15s, so it sat through a second 8s timeout
		// on the same read before the cycle that cured it in 1.3s.
		const provenSinceLastRemedy =
			this.lastRemoteApplyAt > this.lastNetworkCycleAt;
		const minGapMs =
			provenSinceLastRemedy &&
			source === "catchup" &&
			this.lastCatchupFailureWasTimeout
				? CATCHUP_READ_TIMEOUT_MS
				: this.sameStepFailureCount >= 2 || provenSinceLastRemedy
					? 10_000
					: 30_000;
		if (!eligible || Date.now() - this.lastNetworkCycleAt <= minGapMs) {
			return false;
		}
		this.probeFailureStreak = 0;
		this.resetCatchupFailureTracking();
		// A fresh channel starts with a clean record.
		this.lastReadRescued = false;
		this.lastNetworkCycleAt = Date.now();
		// (Bounded, not open-ended: nothing that goes wrong mid-cycle can
		// leave catch-up shut for good.)
		this.readsResumeAt = Date.now() + NETWORK_CYCLE_SETTLE_MS + 15_000;

		// First attempt on a fresh wedge cycles; every attempt after that, until
		// something actually gets through, restarts the client outright. The
		// counter resets on the next successful catch-up, so an ordinary blip
		// still gets the cheap remedy next time.
		this.wedgeRemedyCount += 1;
		// (A stuck write half escalates on its own count: the head probe
		// getting through resets the read side's every tick.)
		if (source === "ready") {
			this.readyRemedyCount += 1;
			this.readyPingFailures = 0;
		}
		const escalate =
			source === "ready"
				? this.readyRemedyCount > 1
				: this.wedgeRemedyCount > 1;
		const hardRestart = this.hardRestartFn();
		const restart = async (attempt: number) => {
			syncDebugLog("v2:hard-restart", { source, attempt });
			try {
				await withTimeout(hardRestart!(), this.remedyTimeoutMs);
			} catch (error) {
				syncDebugLog("v2:hard-restart-failed", { error: String(error) });
			}
		};
		if (escalate && hardRestart) {
			await restart(this.wedgeRemedyCount);
		} else {
			syncDebugLog("v2:network-cycled", { source });
			let stuck: unknown;
			try {
				// TIMED, like every other wait on the SDK. Untimed, a cycle that
				// never finished held this method open for good - and with it the
				// probe (`probing`) or the catch-up pass (`catchingUp`) that called
				// it, which are the only two things that ever call it again. So the
				// first remedy on a jam was also the last: no further probe, no
				// hard restart, nothing until the app was closed (field capture,
				// 2026-11-27: one cycle, then a minute of silence with three
				// results waiting to upload).
				await withTimeout(
					this.transport.cycleNetwork?.() ?? Promise.resolve(),
					this.remedyTimeoutMs,
				);
			} catch (error) {
				stuck = error ?? new Error("cycle failed");
			}
			// A cycle that could not finish proves the client's queue is jammed
			// (see FirebaseTransport.cycleNetwork): nothing on that client moves
			// until the jam clears, however long that takes. Waiting for the
			// probe to fail twice more and come back here would cost another
			// half minute for the same verdict, so the fresh client goes in now.
			if (stuck !== undefined && hardRestart) {
				syncDebugLog("v2:cycle-stuck", { source, error: String(stuck) });
				this.wedgeRemedyCount += 1;
				if (source === "ready") {
					this.readyRemedyCount += 1;
				}
				await restart(this.wedgeRemedyCount);
			}
		}
		this.readsResumeAt = Date.now() + NETWORK_CYCLE_SETTLE_MS;
		// hardRestart re-establishes the transport's own listeners, but the
		// engine's two are held here and were bound to the dead client.
		this.subscribeAuthority();
		this.subscribeState();
		// Let the rebuilt connection settle before reading through it - but do
		// NOT block on the wait. This runs inside the failing pass's catch, and
		// awaiting here would add the settle to the latency of every failure,
		// including the ones the pre-action guard is sitting on.
		const settle = setTimeout(() => {
			this.readsResumeAt = 0;
			if (!this.stopped) {
				void this.catchUp();
			}
		}, NETWORK_CYCLE_SETTLE_MS);
		const nodeTimeout = settle as unknown as { unref?: () => void };
		if (typeof nodeTimeout?.unref === "function") {
			nodeTimeout.unref();
		}
		return true;
	}

	// Tell the UI this device is visibly behind and working on it. Never fires
	// for the ordinary one-version live apply - only for a real walk (a big
	// gap) or when fetches are failing and retrying, which is exactly when a
	// user staring at a quiet screen starts doubting the app.
	// (`applied` and `head` are versions: the indicator counts from where
	// this catch-up began, not from the league's first version, which read
	// 99% every time.)
	private reportCatchUpProgress(applied: number, head: number) {
		if (!this.catchUpPillShown || applied < this.catchUpFrom) {
			this.catchUpFrom = applied;
		}
		this.catchUpPillShown = true;
		const done = applied - this.catchUpFrom;
		const total = Math.max(done, head - this.catchUpFrom);
		try {
			this.onCatchUpProgress?.(
				this.catchUpBeats.length > 0
					? { done, total, beats: [...this.catchUpBeats] }
					: { done, total },
			);
		} catch {
			// Display only.
		}
	}

	// One version applied while the indicator shows: what it was, if it was
	// anything to show.
	private async noteCatchUpBeat(action: string, changeset: Changeset) {
		try {
			const beat = await versionBeat(
				this.catchUpBeatSeq + 1,
				action,
				changeset,
			);
			if (beat) {
				this.catchUpBeatSeq = beat.seq;
				this.catchUpBeats.push(beat);
				if (this.catchUpBeats.length > CATCH_UP_BEATS_KEPT) {
					this.catchUpBeats.shift();
				}
			}
		} catch {
			// Display only.
		}
	}

	private clearCatchUpProgress() {
		this.catchUpBeats = [];
		if (!this.catchUpPillShown) {
			return;
		}
		this.catchUpPillShown = false;
		try {
			this.onCatchUpProgress?.(undefined);
		} catch {
			// Display only.
		}
	}

	// Consecutive health ticks spent with the head known to be past what's
	// applied, plus the last figures this path pushed (so a stuck state logs
	// once, not once per tick).
	private stuckBehindTicks = 0;
	private lastStuckReport = "";

	// Called from the 5s health tick. The pill's other triggers - a big walk,
	// a failing fetch - both miss the case from the field: the device KNOWS a
	// version is coming (the listener delivered the pointer), but the apply is
	// silently slow (an IndexedDB stall mid-transaction, a wedge no fetch
	// timeout covers), the gap is small, and nothing fails. The screen showed
	// nothing for 30 seconds and then a signing appeared out of nowhere. Two
	// ticks of known-behind is the line between "ordinary live apply" (sub-
	// second to a few seconds, stays quiet) and "the user deserves to know a
	// change is in flight".
	reportIfStuckBehind(): void {
		if (this.stopped) {
			return;
		}
		if (this.roomVersion <= this.appliedMirror) {
			this.stuckBehindTicks = 0;
			this.lastStuckReport = "";
			// A finished walk clears its own pill; this only mops up one raised
			// here after the gap closed with no walk in flight to clear it.
			if (this.catchUpPillShown && !this.catchingUp) {
				this.clearCatchUpProgress();
			}
			return;
		}
		this.stuckBehindTicks += 1;
		if (this.stuckBehindTicks < 2) {
			return;
		}
		const report = `${this.appliedMirror}/${this.roomVersion}`;
		if (report !== this.lastStuckReport) {
			this.lastStuckReport = report;
			this.reportCatchUpProgress(this.appliedMirror, this.roomVersion);
		}
		// Belt to the listener handler's suspender: if nothing is working on
		// the gap (the handler's kick was swallowed by a race, or the walk
		// died without rethrowing), start one. Single-flight + backoff make a
		// redundant kick free.
		if (!this.catchingUp) {
			void this.catchUp(this.roomState);
		}
	}

	stop() {
		this.stopped = true;
		this.lateNotices.stop();
		this.clearCatchUpProgress();
		this.clearCatchupRetryTimer();
		if (this.authorityRestartTimer !== undefined) {
			clearTimeout(this.authorityRestartTimer);
			this.authorityRestartTimer = undefined;
		}
		this.authorityUnsubscribe?.();
		this.authorityUnsubscribe = undefined;
		this.stateUnsubscribe?.();
		this.stateUnsubscribe = undefined;
	}

	// ---- Authority / coordination surface ----------------------------------

	isAuthority(): boolean {
		return this.authority?.holderId === this.transport.clientId;
	}

	getAuthority(): Authority | undefined {
		return this.authority;
	}

	// "Host" means the device currently in charge of simming, read live from the
	// shared authority doc - NOT the isHost flag this session was constructed
	// with.
	//
	// The flag only ever answers "should I claim authority on connect", and it
	// is set once and never cleared. Its one consumer is the notification
	// builder, which stays silent about a sim unless the device that ran it is
	// the simmer (otherwise a room gets the same result announced twice). Read
	// off the flag, that silence landed on the WRONG device: join a room as a
	// follower, press "Sim here" (which claims authority in memory but does not
	// rewrite the persisted session), then reopen the app - the authority doc
	// still holds this device's uid, so it is genuinely the simmer and the Play
	// menu works, but the flag reconstructed as false. Every sim it ran went out
	// to everyone's league with no notification to anyone.
	getIsHost(): boolean {
		return this.isAuthority();
	}

	async claimAuthority() {
		await this.transport.claimAuthority?.(
			this.transport.clientId,
			this.localName,
		);
	}

	// Claim ONLY if the room has nobody in charge of simming.
	//
	// Connecting used to claim outright whenever this device was the room's
	// original creator, and that flag is persisted - so every reconnect took
	// simming away from whoever actually had it. A phone waking up, a tab
	// reloading, an app resuming: each one silently moved sim control to a
	// device that then sat idle, which stopped auto play dead and left the room
	// unable to sim while still reporting a holder. Handing over is an explicit
	// act ("Sim here"), never a side effect of reconnecting.
	//
	// Returns whether it claimed.
	async claimAuthorityIfVacant(): Promise<boolean> {
		if (!(await this.waitForAuthoritySnapshot())) {
			// Never saw the doc, so vacant and taken are indistinguishable. Do
			// nothing: failing to claim costs one "Sim here" press, while claiming
			// wrongly silently kills someone else's session.
			return false;
		}
		if (this.authority !== undefined) {
			return false;
		}
		await this.claimAuthority();
		return true;
	}

	// Resolves true once the authority doc has actually been delivered at least
	// once (its value may legitimately be "nobody"), false if it never arrives.
	private async waitForAuthoritySnapshot(timeoutMs = 5000): Promise<boolean> {
		if (this.authorityLoaded) {
			return true;
		}
		if (this.transport.subscribeAuthority === undefined) {
			// Transport has no authority support at all, so there is no holder to
			// displace and nothing to wait for.
			return true;
		}
		return new Promise<boolean>((resolve) => {
			let settled = false;
			const waiter = () => {
				if (settled) {
					return;
				}
				settled = true;
				clearTimeout(timer);
				resolve(true);
			};
			const timer = setTimeout(() => {
				if (settled) {
					return;
				}
				settled = true;
				this.authorityLoadedWaiters = this.authorityLoadedWaiters.filter(
					(w) => w !== waiter,
				);
				resolve(false);
			}, timeoutMs);
			const nodeTimer = timer as unknown as { unref?: () => void };
			if (typeof nodeTimer?.unref === "function") {
				nodeTimer.unref();
			}
			this.authorityLoadedWaiters.push(waiter);
		});
	}

	// Rename this device, and push the new name everywhere the room stores a copy
	// of it. Two copies exist and both go stale on their own:
	//  - the authority doc, written once at claim time, so a rename while holding
	//    authority must rewrite it or the room shows the old name until the next
	//    claim (which may never come);
	//  - the member doc, which is what the Cloud Function puts in push payloads.
	// Merges, so it never disturbs the fcmToken or tid already stored there.
	async setLocalName(name: string) {
		if (name === "" || name === this.localName) {
			return;
		}
		this.localName = name;
		if (this.isAuthority()) {
			await this.claimAuthority();
		}
		await this.transport.registerMember?.(this.transport.clientId, { name });
	}

	markRoomBusy(position?: unknown): void {
		if (!this.isAuthority()) {
			return;
		}
		this.busyMarked = true;
		// (A clear still being retried from the last advance must not wipe this
		// one's lease.)
		this.busyClears += 1;
		const until = roomNow() + advanceLeaseMs(BUSY_LEASE_MS);
		this.busyStampedUntil = until;
		this.busyForWritten = "";
		syncDebugLog("v2:busy-mark", { until: new Date(until).toISOString() });
		this.transport
			.publishBusy?.(until, position as any, undefined, syncRunId())
			.catch((error) => {
				syncDebugLog("v2:busy-mark-failed", { error: String(error) });
			});
		void startRunBeat(this.transport, until - roomNow(), "sim");
	}

	// An advance under way here (see advanceLease.ts): the room is cleared
	// only when the last one ends.
	beginAdvance(): void {
		this.advances += 1;
	}

	// Whether an advance of the league is under way on this device (a sim
	// started here, or a ready-up step it claimed).
	inAdvance(): boolean {
		return this.advances > 0;
	}

	endAdvance(position?: unknown): void {
		this.advances = Math.max(0, this.advances - 1);
		if (this.advances === 0) {
			void this.clearRoomBusyOnceUploaded(position);
		}
	}

	// The room stays held until what this device advanced is in the cloud. An
	// advance whose upload only queued (a timeout, the connection dropping)
	// used to clear the mark at once: held followers' small edits went straight
	// up, ahead of the sim they had been waiting out, and the sim then landed
	// over them. Now the mark is cleared when the outbox empties (doDrain), or
	// lapses with its lease if it never does.
	private async clearRoomBusyOnceUploaded(position?: unknown) {
		let waiting = 0;
		try {
			waiting = await this.pendingUploadCount();
		} catch {
			// Can't tell: clear as before.
		}
		if (this.advances > 0) {
			// Another advance began meanwhile; its end clears.
			return;
		}
		if (waiting === 0) {
			this.busyUntilUploaded = false;
			this.clearRoomBusy(position);
			return;
		}
		this.busyUntilUploaded = true;
		syncDebugLog("v2:busy-held-until-uploaded", { waiting });
	}

	// This device's own mark, and not this run's: the app was closed, or loaded
	// again, in the middle of an advance. It said the league was being simmed
	// until its time was up - ten minutes with the smart CPU on - and league
	// mates could do nothing meanwhile. What that run had ready to go up still
	// goes first.
	private async clearMarkLeftBehind() {
		const underWay = () => this.busyMarked || this.advances > 0;
		if (underWay() || this.busyUntilUploaded) {
			return;
		}
		let waiting = 0;
		try {
			waiting = await this.pendingUploadCount();
		} catch {
			// Can't tell.
		}
		if (this.stopped || underWay()) {
			return;
		}
		syncDebugLog("v2:busy-left-behind", { waiting });
		if (waiting > 0) {
			this.busyUntilUploaded = true;
		} else {
			this.clearRoomBusy();
		}
	}

	// Before a step of an advance under way: the busy mark renewed once half
	// its lease is gone, and the write waited for - the step may hold the
	// worker for minutes (the smart CPU), and no timer or write runs then. A
	// stamped lease that ran out mid-sim let followers publish into it, and
	// the sim's whole records then landed over their edits. Best effort: a
	// write that fails or hangs leaves the step to run on the lease it has.
	async holdRoomBusy(): Promise<void> {
		if (this.advances === 0 || !this.isAuthority()) {
			return;
		}
		const lease = advanceLeaseMs(BUSY_LEASE_MS);
		const now = roomNow();
		// A ready-up step this device holds: the mark names it, and lasts
		// only while its claim is this run's and beating (isRoomBusy).
		const hold = currentStepHold(this.code ?? "");
		const busyFor =
			hold?.running === true
				? { draftKey: hold.stageKey, pick: hold.step, run: syncRunId() }
				: undefined;
		const busyForKey = busyFor ? `${busyFor.draftKey}:${busyFor.pick}` : "";
		if (
			this.busyMarked &&
			this.busyStampedUntil - now > lease / 2 &&
			this.busyForWritten === busyForKey
		) {
			return;
		}
		this.busyMarked = true;
		this.busyClears += 1;
		const until = now + lease;
		this.busyStampedUntil = until;
		this.busyForWritten = busyForKey;
		const write = this.transport.publishBusy?.(
			until,
			undefined,
			busyFor,
			syncRunId(),
		);
		void startRunBeat(this.transport, lease, "sim");
		if (!write) {
			return;
		}
		try {
			await withTimeout(write, BUSY_HOLD_TIMEOUT_MS);
			syncDebugLog("v2:busy-hold", { until: new Date(until).toISOString() });
		} catch (error) {
			syncDebugLog("v2:busy-hold-failed", { error: String(error) });
		}
	}

	// Cleared by the device that stamped it, whatever its view of the room
	// says at that moment. It used to ask isAuthority() first, and that reads
	// false for as long as the authority listener is reconnecting - so a blip
	// at the end of an advance skipped the clear, and every follower sat out
	// the rest of the three-minute lease, its changes held as "the league is
	// simming" with nothing being simmed. (Writing it while somebody else
	// holds the room is refused by the rules, so this only ever clears our
	// own.) A write that fails is tried again, for the same reason.
	clearRoomBusy(position?: unknown): void {
		if (!this.busyMarked && !this.isAuthority()) {
			return;
		}
		this.busyMarked = false;
		stopRunBeat("sim");
		this.busyClears += 1;
		const clear = this.busyClears;
		const attempt = (n: number) => {
			// (Stood down if the room was stamped again, or cleared again, since.)
			if (this.stopped || clear !== this.busyClears) {
				return;
			}
			const write = this.transport.publishBusy?.(0, position as any);
			if (!write) {
				return;
			}
			write.then(
				() => {
					syncDebugLog("v2:busy-clear", { attempt: n });
				},
				(error) => {
					syncDebugLog("v2:busy-clear-failed", {
						attempt: n,
						error: String(error),
					});
					if (n < BUSY_CLEAR_TRIES) {
						unrefTimer(setTimeout(() => attempt(n + 1), 1000 * 2 ** n));
					}
				},
			);
		};
		attempt(1);
	}

	// An advance of ours was just discarded and this device is restoring to
	// the room's truth: whatever it shows as done may not be.
	isRestoringAfterDiscard(): boolean {
		return this.mustRecoverFromCheckpoint || this.revertingStep;
	}

	// Another device is running a ready-up step it claimed (stepClaim.ts).
	// Caught up and not restoring, this device's own league says which steps
	// are already done, so a claim whose "done" mark never landed doesn't hold
	// the room once the step's result is here.
	stepClaimedElsewhere(): boolean {
		return (
			foreignStepClaim(
				this.transport.clientId,
				Date.now(),
				this.isCaughtUp() && !this.mustRecoverFromCheckpoint,
			) !== undefined
		);
	}

	isRoomBusy(): boolean {
		if (this.isAuthority()) {
			return false;
		}
		if (this.stepClaimedElsewhere()) {
			return true;
		}
		const busyUntil = this.authority?.busyUntil ?? 0;
		if (busyUntil <= roomNow()) {
			return false;
		}
		// A mark for a ready-up step is that step's claim's: once its holder
		// has gone quiet, or the step was taken over, nobody is running it.
		const busyFor = this.authority?.busyFor;
		return !(
			this.markOfGone === this.busyMarkKey() ||
			(busyFor !== undefined &&
				busyStepGone(busyFor, this.authority!.holderId, currentStepClaim()))
		);
	}

	private busyMarkKey(): string {
		const { busyRun, busyUntil } = this.authority ?? {};
		return `${busyRun}:${busyUntil}`;
	}

	// WHETHER WHOEVER IS SIMMING IS STILL THERE. A phone closed in the middle of
	// a sim leaves the league marked busy, and league mates' moves waited out
	// the rest of its time: ten minutes with the smart CPU on. While the mark
	// stands its page says every few seconds that it is there, as for the games
	// it claimed (common/runBeat.ts), so once that has stopped for
	// HOLDER_QUIET_MS nobody is simming. (Should that device come back in the
	// middle of it, what it simmed is behind the room and is done again; and its
	// next step marks the league busy anew.) Called every few seconds.
	async watchBusyMark(): Promise<void> {
		const { authority } = this;
		const key = this.busyMarkKey();
		if (
			!authority?.busyRun ||
			authority.busyFor !== undefined ||
			authority.server ||
			!this.transport.readRunBeat ||
			!this.isRoomBusy()
		) {
			return;
		}
		const now = Date.now();
		if (this.markSeen?.key !== key) {
			this.markSeen = { key, at: now, askedAt: now };
		}
		const seen = this.markSeen;
		if (now - seen.at < HOLDER_QUIET_MS || now - seen.askedAt < BUSY_ASK_MS) {
			return;
		}
		seen.askedAt = now;
		let heardAt: number | undefined;
		try {
			heardAt = await this.transport.readRunBeat(authority.busyRun);
		} catch (error) {
			syncDebugLog("v2:busy-ask-failed", { error: String(error) });
			return;
		}
		// (Never heard since it was marked: it can't say so, and the mark lasts
		// its time.)
		const markedAt = authority.busyUntil! - advanceLeaseMs(BUSY_LEASE_MS);
		if (
			this.stopped ||
			this.busyMarkKey() !== key ||
			heardAt === undefined ||
			heardAt < markedAt - 10_000 ||
			roomNow() - heardAt < HOLDER_QUIET_MS
		) {
			return;
		}
		this.markOfGone = key;
		syncDebugLog("v2:busy-holder-gone", {
			holder: authority.holderName,
			quietForMs: Math.round(roomNow() - heardAt),
			leftMs: Math.round(authority.busyUntil! - roomNow()),
		});
		void this.drainOutbox();
	}

	// Queued changes are waiting out a sim, not stuck behind a broken
	// connection. Two very different things to tell someone.
	isHeldForSim(): boolean {
		return this.heldForSim;
	}

	// The other members' schools (coached or followed), for their schools'
	// game pushes. This device's own is left out: it never gets its own pushes.
	//
	// Asked for between a sim and its place in the queue (afterAction), so a bad
	// connection is not waited for: then it's what they were when last read.
	async readMemberSchools(): Promise<MemberSchool[]> {
		const reading = this.transport.readMembers?.().then((members) => {
			this.membersRead = members;
		});
		try {
			await withTimeout(Promise.resolve(reading), MEMBERS_WAIT_MS);
		} catch (error) {
			syncDebugLog("v2:members-unread", { error: String(error) });
		}
		const members = this.membersRead;
		const out: MemberSchool[] = [];
		for (const { uid, tid, sid } of members) {
			if (
				uid !== this.transport.clientId &&
				typeof tid === "number" &&
				typeof sid === "number"
			) {
				out.push({ tid, sid });
			}
		}
		return out;
	}

	private membersRead: Awaited<
		ReturnType<NonNullable<SyncTransport["readMembers"]>>
	> = [];

	// The teams with a device in the middle of a live game, whose pushes wait
	// for the end of it.
	async readHoldingTids(): Promise<Set<number>> {
		const tids = new Set<number>();
		for (const {
			tid,
			holding,
			holdingTid = tid,
		} of (await this.transport.readMembers?.()) ?? []) {
			if (holding && typeof holdingTid === "number") {
				tids.add(holdingTid);
			}
		}
		return tids;
	}

	// The teams there are phones for, and of those, the ones whose GM is in the
	// middle of a live game on another device. (That device's own are held for
	// it: a team with no other has nothing to wait for.)
	private async whoIsPlaying() {
		// (A day's news is asked about one by one, and all at once.)
		if (!this.playingRead || Date.now() - this.playingRead.at > 5000) {
			this.playingRead = { at: Date.now(), who: this.readWhoIsPlaying() };
		}
		return this.playingRead.who;
	}

	private playingRead:
		| { at: number; who: ReturnType<SyncEngineV2["readWhoIsPlaying"]> }
		| undefined;

	private async readWhoIsPlaying(): Promise<{
		busy: Set<number>;
		all: number[];
		watched: Set<number>;
	}> {
		const watched = new Set<number>();
		const busy = new Set<number>();
		const all = new Set<number>();
		const { clientId } = this.transport;
		try {
			const read = Promise.resolve(this.transport.readMembers?.() ?? []);
			const members = (await withTimeout(read, MEMBERS_WAIT_MS)).map((member) =>
				member.uid === clientId
					? { ...member, holding: this.isPlayingLive() }
					: member,
			);
			for (const { uid, tid, phone, holding, holdingGid } of members) {
				// (This one's own: isLive.)
				if (holding && uid !== clientId && typeof holdingGid === "number") {
					watched.add(holdingGid);
				}
				if (!phone || typeof tid !== "number") {
					continue;
				}
				all.add(tid);
				if (
					members.some(
						(other) =>
							other.uid !== uid &&
							other.holding &&
							(other.holdingTid ?? other.tid) === tid,
					)
				) {
					busy.add(tid);
				}
			}
		} catch (error) {
			// (Told, then: nothing says that anybody is.)
			syncDebugLog("v2:members-unread", { error: String(error) });
			busy.clear();
			watched.clear();
		}
		return { busy, all: [...all], watched };
	}

	async registerMember(member: SyncMember) {
		this.localName = member.name || this.localName;
		await this.transport.registerMember?.(this.transport.clientId, member);
	}

	// False: one with the same onceId was already sent (see SyncNotification).
	// One that would give a live game away is sent once that's over
	// (lateNotices.ts).
	async publishNotification(
		notification: SyncNotification,
	): Promise<boolean | undefined> {
		return await this.lateNotices.tell(notification);
	}

	readonly lateNotices = createLateNotices({
		// (Read as it's asked: there's none yet as this is made.)
		transport: () => this.transport,
		send: (notification) => this.sendNotification(notification),
		isLive: (gids) => this.isLiveInRoom(gids),
		playing: () => this.whoIsPlaying(),
	});

	private async sendNotification(notification: SyncNotification) {
		const settled = this.onNotification?.(notification);
		// (For nobody's phone, and told by this device only.)
		if (
			notification.targetTids?.length === 0 &&
			notification.onceId === undefined
		) {
			settled?.(true);
			return true;
		}
		try {
			const sent = await this.transport.publishNotification?.({
				...notification,
				authorId: this.transport.clientId,
				authorName: this.localName,
			});
			settled?.(sent !== false);
			return sent;
		} catch (error) {
			settled?.(false);
			throw error;
		}
	}

	// ---- Health / readiness surface -----------------------------------------

	isCaughtUp(): boolean {
		return this.appliedMirror >= this.roomVersion;
	}

	isReady(): boolean {
		return (
			this.stateListenerHealthy &&
			this.authorityListenerHealthy &&
			Date.now() < this.readyUntil
		);
	}

	// Report a CHANGE in readiness. Edge-triggered off a remembered value rather
	// than off isReady() read twice around the mutation: the callers that matter
	// most (a listener error handler) have already flipped the health flag by
	// the time they get here, so "was it ready a moment ago" cannot be
	// reconstructed from the current state - and reconstructing it wrong means
	// the UI never hears that the connection died.
	private pushReady() {
		const ready = this.isReady();
		if (ready !== this.lastReportedReady) {
			this.lastReportedReady = ready;
			this.onReadyChange?.(ready);
		}
	}

	private markNotReady() {
		this.readyUntil = 0;
		this.pushReady();
	}

	async ensureReady(force = false): Promise<void> {
		// A dead listener is recoverable, so try to recover it here rather than
		// failing until the restart timer gets around to it - but do not claim
		// readiness on a connection whose live half is down.
		if (!this.stateListenerHealthy) {
			this.subscribeState();
		}
		if (!this.authorityListenerHealthy) {
			this.subscribeAuthority();
		}
		if (!this.stateListenerHealthy || !this.authorityListenerHealthy) {
			this.markNotReady();
			throw new Error("Cloud sync listeners are not ready.");
		}
		if (!force && Date.now() < this.readyUntil) {
			return;
		}
		// Single-flight: the pre-action guard can fire several of these at once
		// (a burst of edits), and they would otherwise each pay for their own
		// round trip.
		if (this.readyProbe) {
			return this.readyProbe;
		}
		// TIMED, without exception: a raw Firestore write buffers forever on a
		// wedged/offline channel, and this is awaited by the pre-action guard
		// for every sim click - an unbounded hang here was a Play button that
		// did NOTHING, with no toast and no log, while ordinary edits (which
		// skip the forced ping once ready) kept working. A timeout throws, the
		// guard catches it, and the user sees "Cloud sync is not ready".
		this.readyProbe = (async () => {
			const started = Date.now();
			try {
				await withTimeout(
					this.transport.ping?.() ?? Promise.resolve(),
					CATCHUP_READ_TIMEOUT_MS,
				);
				if (this.readyPingFailures > 0 || this.readyRemedyCount > 0) {
					syncDebugLog("v2:ready-restored", {
						ms: Date.now() - started,
						failures: this.readyPingFailures,
						remedies: this.readyRemedyCount,
					});
				}
				this.readyPingFailures = 0;
				this.readyRemedyCount = 0;
				this.readyUntil = Date.now() + READY_TTL_MS;
				this.pushReady();
			} catch (error) {
				this.readyPingFailures += 1;
				syncDebugLog("v2:ready-ping-failed", {
					ms: Date.now() - started,
					error: String(error),
					inARow: this.readyPingFailures,
				});
				this.markNotReady();
				// Twice in a row is ~16s of writes going nowhere: the same cure
				// as a stuck read, a fresh channel, then a fresh client.
				if (this.readyPingFailures >= 2) {
					void this.maybeCycleNetwork("ready");
				}
				throw error;
			}
		})().finally(() => {
			this.readyProbe = undefined;
		});
		return this.readyProbe;
	}

	// MUST return a boolean: the worker's pre-action guard does
	// `const live = await engine.verifyConnection(...)` and refuses the action
	// when falsy. (Returning void here would silently block every cloud-tracked
	// action in a v2 room.)
	async verifyConnection(force = false): Promise<boolean> {
		if (this.transport.verifyConnection) {
			return (await this.transport.verifyConnection(force)) ?? true;
		}
		try {
			await this.transport.ping?.();
			return true;
		} catch {
			return false;
		}
	}

	contactAge(): number | undefined {
		return (this.transport as any).contactAge?.();
	}

	isBusyApplying(): boolean {
		return this.catchingUp;
	}

	// A catch-up pass, unless one is running or there is nothing to catch up
	// on. For the pre-action guard's wait (catchUpWait.ts), which looks again
	// every few seconds while behind: a pass queued behind a running one would
	// only re-read the room's head for nothing.
	kickCatchUp(): void {
		if (this.stopped || this.catchingUp || this.isCaughtUp()) {
			return;
		}
		void this.catchUp(this.roomState);
	}

	async waitUntilIdle(timeoutMs: number): Promise<boolean> {
		const deadline = Date.now() + timeoutMs;
		while (this.catchingUp || this.draining) {
			if (Date.now() > deadline) {
				return false;
			}
			await new Promise((resolve) => setTimeout(resolve, 100));
		}
		return true;
	}

	// ---- v1-machinery surface, answered honestly ----------------------------
	// These exist so connect.ts and views consuming the engine work unchanged.
	// The machinery they report on has no v2 counterpart.

	getPersistedSeq(): number {
		return this.appliedMirror;
	}

	adoptSnapshotWatermark(_seq: number): void {}

	isResyncing(): boolean {
		return false;
	}

	markResyncNeeded(): void {
		// A v2 device that suspects itself just catches up; there is no marker
		// protocol because there is nothing else catch-up could do.
		void this.catchUp();
	}

	hasRebuildingBatches(): boolean {
		return false;
	}

	hasChangesSubscription(): boolean {
		return this.stateUnsubscribe !== undefined;
	}

	startChangesSubscription(): void {}

	// When the live listener last DELIVERED, not when the room last wrote. The
	// two look identical on a quiet room and completely different on a dead
	// listener, which is the only distinction this field exists to draw.
	getLastChangesDeliveryAt(): number {
		return this.lastStateDeliveryAt;
	}

	// Same shape as v1's, so the debug page and drive-catch-up logging consume
	// either engine. The v1-only fields report the honest constants.
	getCatchUpDiagnostics() {
		return {
			caughtUp: this.isCaughtUp(),
			persistedSeq: this.appliedMirror,
			maxSeq: this.roomVersion,
			behind: Math.max(0, this.roomVersion - this.appliedMirror),
			pendingBatches: 0,
			rebuilding: 0,
			pendingBatchDetail: [] as unknown[],
			applyFailed: false,
			failedApplies: 0,
			catchingUp: this.catchingUp,
			progressDone: this.appliedMirror,
			progressTotal: this.roomVersion,
			liveSubscription: this.hasChangesSubscription(),
		};
	}

	// What this device has seen the chain do, newest last, capped. Not a read of
	// the room's log: v2 prunes deltas behind the checkpoint, so there is no
	// durable log to page back through - the honest answer is this session's
	// versions, which is also the answer that matters when the question is "is
	// anything reaching this device". Costs nothing and reads nothing.
	async fetchRecentLog(limit?: number): Promise<ChangesetEntry[]> {
		const n = limit ?? SyncEngineV2.RECENT_VERSIONS_LIMIT;
		return this.recentVersions.slice(-n);
	}

	private noteVersion(entry: {
		version: number;
		authorId: string;
		action: string;
		at: number;
		records: number;
		attrs?: string[];
	}) {
		this.recentVersions.push({
			id: `v${entry.version}`,
			authorId: entry.authorId,
			seq: entry.version,
			action: entry.action,
			changeset: { changes: [] },
			records: entry.records,
			attrs: entry.attrs ?? [],
			at: entry.at,
		});
		if (this.recentVersions.length > SyncEngineV2.RECENT_VERSIONS_LIMIT) {
			this.recentVersions.splice(
				0,
				this.recentVersions.length - SyncEngineV2.RECENT_VERSIONS_LIMIT,
			);
		}
	}

	// The v2 line for the sync-page log capture: chain state at a glance.
	getV2SnapshotLine(): string {
		return `protocol=v2 appliedVersion=${this.appliedMirror} roomVersion=${this.roomVersion} checkpointVersion=${this.roomState?.checkpointVersion ?? "none"} roomAction=${this.roomState?.action ?? "—"}`;
	}

	// A "full resync" in v2 is just the ordinary catch-up: there is exactly one
	// recovery path, and this is it.
	async resyncAll(_options?: { windowEntries?: number }): Promise<{
		total: number;
		applied: number;
		incomplete: number;
		failed: boolean;
	}> {
		const before = this.appliedMirror;
		const ok = await this.catchUp();
		const applied = Math.max(0, this.appliedMirror - before);
		return {
			total: applied,
			applied,
			incomplete: ok ? 0 : 1,
			failed: !ok,
		};
	}

	// The Force Resync button, v2 edition.
	//
	// resyncAll above is NOT that button, and using it for one was the bug: an
	// ordinary catch-up finds nothing to do the instant applied === roomVersion,
	// which is precisely the state someone pressing this is in. Their counter
	// agrees with the room; it is the DATABASE that looks wrong. So the button
	// does not ask catch-up to go find work - it declares the local database
	// untrustworthy and snaps it back to a state the chain vouches for, then
	// walks the tail.
	//
	// Same machinery a discarded stale advance already uses. The only difference
	// is who decided, and that matters in one place: the automatic backoffs
	// exist to stop a failing restore from looping, and a person who just
	// clicked is not a loop. Clear them and go.
	async forceCheckpointRestore(): Promise<{
		total: number;
		applied: number;
		incomplete: number;
		failed: boolean;
	}> {
		if (!this.transport.fetchRoomV2State || !this.transport.fetchV2Checkpoint) {
			throw new Error("This room does not support checkpoint recovery.");
		}
		// Server-fresh, because the whole premise is that this device's own view
		// of things is suspect.
		const state = await withTimeout(
			this.transport.fetchRoomV2State(),
			CATCHUP_READ_TIMEOUT_MS,
		);
		if (!state) {
			throw new Error("Couldn't read the room. Check your connection.");
		}
		if (
			state.checkpointVersion === undefined ||
			state.checkpointChunkCount === undefined
		) {
			// No recovery point to snap back to (rooms run without checkpoints).
			// What can still be done for certain: walk the room's last versions
			// again over this database (replayRecentVersions). Never a no-op
			// reported as success - the walk re-applies every one of them.
			return this.replayRecentVersions(state);
		}

		const restoresBefore = this.checkpointRestores;
		this.mustRecoverFromCheckpoint = true;
		this.lastCheckpointAttempt = undefined;
		this.resetCatchupFailureTracking();
		this.wedgeRemedyCount = 0;
		this.lastCatchupFailureAt = 0;
		syncDebugLog("v2:force-checkpoint-restore", {
			applied: this.appliedMirror,
			checkpointVersion: state.checkpointVersion,
			roomVersion: state.version,
		});

		const ok = await this.catchUp(state);
		// Never leave the flag armed on the way out: every later catch-up would
		// drag the whole league back down again.
		this.mustRecoverFromCheckpoint = false;

		// Whether the checkpoint itself landed, which is the part the user asked
		// for. The tail after it is ordinary catch-up work that the health tick
		// finishes on its own, so a walk that stalled there is "not finished
		// yet", not "your league is still wrong".
		if (this.checkpointRestores === restoresBefore) {
			throw new Error(
				"Couldn't restore from the room's checkpoint. It may be damaged - whoever is in charge of simming just needs the app open for a few minutes so a fresh one publishes, then try again.",
			);
		}
		return {
			total: 1,
			applied: 1,
			incomplete: ok ? 0 : 1,
			failed: false,
		};
	}

	// THE ROOM'S LAST VERSIONS WALKED AGAIN OVER THIS DATABASE, for a room
	// with no checkpoint to restore from.
	//
	// The marker is the one thing that says which versions this database holds,
	// and one of this device's own publishes can move it without the data: a
	// step that ran here, was queued, and lost its page before the cache was
	// saved (sims hold the cache in memory) is published by the next start of
	// the app, which writes the marker over a database that never had the
	// step. Every later catch-up then skips the one version this device lacks.
	// A league mate's 12-21 computer sat on a free agency day the whole room
	// had already played that way.
	//
	// The walk goes on through the room's head, and laid in order every
	// version sets its own fields again, so every record the last
	// RECENT_REPLAY_VERSIONS touch ends as the room has it, whatever this
	// database held. But a version's patch was made against the record as it
	// stood then, and this database holds it newer (or older, or in a shape
	// its own day left), so up to the head as it is now the walk lays patches
	// loosely (REPLAY_THROUGH_KEY, written with the marker so a reload partway
	// goes on with it). Without that the first patch that didn't line up held
	// the device behind for good (12-21: "no numPlayersTradedAwayNormalized"
	// at the 18th version of the walk - a free agent's field that a later
	// signing had removed). A walk already under way goes on from where it is,
	// not back again. Refused with changes still waiting to upload: those were
	// made over this database as it is, and the walk must not be laid under
	// them.
	private async replayRecentVersions(state: V2StateDoc): Promise<{
		total: number;
		applied: number;
		incomplete: number;
		failed: boolean;
	}> {
		if ((await this.pendingUploadCount()) > 0) {
			throw new Error(
				"This device still has changes waiting to upload. Let them go up first, then try again.",
			);
		}
		const applied = await readAppliedVersion();
		const through = await readReplayThrough();
		const from =
			through !== undefined && applied < through
				? applied
				: Math.max(
						0,
						Math.min(applied, state.version) - RECENT_REPLAY_VERSIONS,
					);
		const replayThrough = Math.max(through ?? 0, state.version);
		syncDebugLog("v2:replay-recent", {
			applied,
			from,
			replayThrough,
			roomVersion: state.version,
		});
		await this.writeMarker(from, replayThrough);
		this.appliedMirror = from;
		this.lastCheckpointAttempt = undefined;
		this.resetCatchupFailureTracking();
		this.wedgeRemedyCount = 0;
		this.lastCatchupFailureAt = 0;
		const ok = await this.catchUp(state);
		const after = await readAppliedVersion();
		syncDebugLog("v2:replay-recent-done", { from, after, ok });
		return {
			total: state.version - from,
			applied: Math.max(0, after - from),
			incomplete: after < state.version ? 1 : 0,
			failed: !ok,
		};
	}

	// THIS DEVICE'S COPY ISN'T THE ROOM'S, and a version says so: what it changed
	// in a record doesn't line up with the record here. Waiting doesn't help, the
	// version stays what it is. A device used to stop at it for good, whatever the
	// league went on to play, until its GM pressed Force full resync (12-28, a
	// test league: one player signed twice, and two phones never got another day).
	//
	// So first what that button does: the room's last versions laid again, which
	// brings back whatever this database missed of them. If the version still
	// doesn't line up, or this device has changes waiting that were made on its
	// copy as it is, the version is laid as far as it fits: a few fields of one
	// record may then not be the room's, and the league goes on.
	private async mendMisfit(version: number, error: unknown): Promise<void> {
		const applied = await readAppliedVersion();
		const walkBack =
			version - this.walkedBackFor >= RECENT_REPLAY_VERSIONS &&
			this.takenUnsaved === 0 &&
			!changeTracker.unqueued() &&
			(await readReplayThrough()) === undefined &&
			(await this.pendingUploadCount()) === 0;
		syncDebugLog("v2:misfit", {
			version,
			applied,
			walkBack,
			error: String(error),
		});
		if (walkBack) {
			this.walkedBackFor = version;
			const from = Math.max(0, applied - RECENT_REPLAY_VERSIONS);
			await this.writeMarker(from, applied);
			this.appliedMirror = from;
		} else {
			this.whatFitsThrough = version;
		}
	}

	// ---- Catch-up: the ONE recovery path ------------------------------------

	catchUp(hintState?: V2StateDoc): Promise<boolean> {
		// Back off after a failed pass, ALWAYS.
		//
		// This used to back off only when the room version had not moved since
		// the last failure, on the theory that a moving room means something has
		// changed and is worth another go. That is backwards. A device that is
		// behind and failing is by definition watching the room move away from
		// it, so the one case the guard excluded was the only case that mattered.
		// With another device simming, roomVersion changed on every pass and the
		// backoff never engaged at all: a phone stuck on delta@158 started a new
		// read the instant the previous one timed out, every eight seconds,
		// indefinitely.
		//
		// That is not free. Firestore's getDoc cannot be cancelled, so every
		// abandoned attempt leaves a read pending on the client forever. Pile up
		// enough and the SDK stops trying and answers "client is offline" to
		// everything - a red dot that no amount of further retrying recovers,
		// because the retrying is what caused it.
		// And never through a connection still settling after a cycle: the
		// settle timer runs the pass that is due.
		if (this.backingOff() || this.settling()) {
			return Promise.resolve(false);
		}
		this.catchUpChain = this.catchUpChain
			.catch(() => false)
			// Checked AGAIN here, at execution time, and this is not redundant.
			// Passes are serialized on this chain, so a call that arrives while
			// one is in flight is queued - and it was admitted by the check above
			// against a `lastCatchupFailureAt` from before the running pass had
			// failed. It then ran the instant that pass failed, skipping the wait
			// entirely. The field capture showed it plainly: three attempts on
			// delta@174 spaced 8.019s and 8.022s apart, which is the read timeout
			// exactly, i.e. each retry starting ~19ms after the previous one gave
			// up, where the ladder should have spaced them 0s, 3s, 8s.
			// (The settle the same: a pass queued behind the one that cycled
			// would otherwise start the moment it finished.)
			.then(() =>
				this.backingOff() || this.settling()
					? false
					: this.doCatchUp(hintState),
			);
		return this.catchUpChain;
	}

	private settling(): boolean {
		return Date.now() < this.readsResumeAt;
	}

	// The walk's read of `version`, with a rescue: still out after
	// readRescueAfterMs, the same document is fetched around the SDK's channel
	// as well, and whichever brings it first wins. Timed from when the walk
	// starts WAITING on it, not when it was prefetched: a read merely queued
	// behind the ones before it is not stuck, and fetching it twice would only
	// slow the line.
	//
	// An SDK read that FAILS (`failed`: its timeout, its errors) does not end
	// a rescue under way - that copy may be most of the way down - and gets
	// one if none was sent yet. The failure stands only if the rescue brings
	// nothing, or is still out RESCUE_MAX_MS after it started.
	private rescueStalled<T>(
		pending: Promise<T>,
		version: number,
		failed: (value: T) => boolean,
		on: {
			started: () => void;
			rescued: (directMs: number) => void;
		},
	): Promise<T> {
		const direct = this.transport.fetchV2DeltaDirect?.bind(this.transport);
		if (!direct) {
			return pending;
		}
		const after = this.lastReadRescued
			? Math.min(this.readRescueAfterMs, READ_RESCUE_SUSPECT_MS)
			: this.readRescueAfterMs;
		return new Promise<T>((resolve) => {
			let done = false;
			let rescue: Promise<boolean> | undefined;
			let directStartedAt = 0;
			let grace: ReturnType<typeof setTimeout> | undefined;
			const controller = new AbortController();
			const startedAt = Date.now();
			const settle = (value: T) => {
				if (done) {
					return;
				}
				done = true;
				clearTimeout(timer);
				clearTimeout(grace);
				controller.abort();
				resolve(value);
			};
			// Resolves whether it delivered.
			const startRescue = () => {
				if (!rescue) {
					syncDebugLog("v2:read-rescue", { version });
					on.started();
					directStartedAt = Date.now();
					rescue = direct(version, controller.signal).then(
						(value) => {
							if (done || value === undefined) {
								return false;
							}
							const directMs = Date.now() - directStartedAt;
							syncDebugLog("v2:read-rescued", {
								version,
								ms: Date.now() - startedAt,
								directMs,
							});
							on.rescued(directMs);
							settle(value as T);
							return true;
						},
						() => false,
					);
				}
				return rescue;
			};
			const timer = setTimeout(() => {
				if (!done) {
					void startRescue();
				}
			}, after);
			unrefTimer(timer);
			void pending.then((value) => {
				if (done) {
					return;
				}
				if (!failed(value)) {
					settle(value);
					return;
				}
				void startRescue().then((delivered) => {
					if (!delivered) {
						settle(value);
					}
				});
				grace = setTimeout(
					() => settle(value),
					Math.max(0, directStartedAt + RESCUE_MAX_MS - Date.now()),
				);
				unrefTimer(grace);
			});
		});
	}

	// Every site that declares the catch-up healthy resets the whole failure
	// picture through here, so the flag and the same-step counter can never
	// outlive the failure they described.
	private resetCatchupFailureTracking() {
		this.catchupFailureStreak = 0;
		this.lastCatchupFailureWasTimeout = false;
		this.lastFailedCatchupStep = undefined;
		this.sameStepFailureCount = 0;
	}

	private clearCatchupRetryTimer() {
		if (this.catchupRetryTimer !== undefined) {
			clearTimeout(this.catchupRetryTimer);
			this.catchupRetryTimer = undefined;
		}
	}

	// Arm ONE retry at backoff expiry after a failed pass that did not cycle
	// the network (a cycle schedules its own follow-up). This adds a trigger
	// and nothing else: catchUp() is already safe to call at any moment from
	// any number of callers - it serializes on the chain and re-checks the
	// backoff at execution time - so the worst this timer can do is run a pass
	// that finds nothing to do.
	private scheduleCatchupRetry() {
		if (this.stopped || this.catchupRetryTimer !== undefined) {
			return;
		}
		const wait =
			CATCHUP_BACKOFF_MS[
				Math.min(this.catchupFailureStreak, CATCHUP_BACKOFF_MS.length - 1)
			]!;
		// A hair past expiry so backingOff() has actually lapsed when it fires.
		this.catchupRetryTimer = setTimeout(() => {
			this.catchupRetryTimer = undefined;
			if (!this.stopped) {
				void this.catchUp();
			}
		}, wait + 50);
		const nodeTimeout = this.catchupRetryTimer as unknown as {
			unref?: () => void;
		};
		if (typeof nodeTimeout?.unref === "function") {
			nodeTimeout.unref();
		}
	}

	private backingOff(): boolean {
		const wait =
			CATCHUP_BACKOFF_MS[
				Math.min(this.catchupFailureStreak, CATCHUP_BACKOFF_MS.length - 1)
			]!;
		return wait > 0 && Date.now() - this.lastCatchupFailureAt < wait;
	}

	// A version that couldn't be read: one being written over, or gone for good.
	private async askIfGone(version: number) {
		if (
			!this.transport.isV2DeltaGone ||
			Date.now() - this.askedIfGoneAt < ASK_IF_GONE_EVERY_MS
		) {
			return;
		}
		this.askedIfGoneAt = Date.now();
		if (
			(await withTimeout(
				this.transport.isV2DeltaGone(version),
				CATCHUP_READ_TIMEOUT_MS,
			)) &&
			!this.stopped
		) {
			this.versionGone = version;
			syncDebugLog("v2:version-gone", { version, room: this.roomVersion });
			this.clearCatchUpProgress();
			this.onVersionGone?.();
		}
	}

	isTooFarBehind(): boolean {
		return this.versionGone !== undefined;
	}

	whenTooFarBehind(tell: () => void) {
		this.onVersionGone = tell;
		if (this.isTooFarBehind()) {
			tell();
		}
	}

	private async doCatchUp(hintState?: V2StateDoc): Promise<boolean> {
		if (
			this.stopped ||
			!this.transport.fetchRoomV2State ||
			this.needsNewerApp !== undefined ||
			this.versionGone !== undefined
		) {
			return false;
		}
		// A step of ours waiting for the room (stepHold.ts): nothing is
		// applied under it. A version from elsewhere landing meanwhile means
		// the room has turned the step down - its publish finds that out, the
		// step is dropped, and this walk runs then over the saved league.
		const hold = currentStepHold(this.code ?? "");
		if (hold && !hold.settling) {
			if (this.catchUpHeldFor !== hold.id) {
				this.catchUpHeldFor = hold.id;
				syncDebugLog("v2:catch-up-held-for-step", {
					stageKey: hold.stageKey,
					step: hold.step,
				});
			}
			return false;
		}
		// Same wall as the apply layer, hit BEFORE any network work: remote
		// state must never be applied over a league this session doesn't own.
		if (!checkApplyGuard()) {
			return false;
		}
		this.catchingUp = true;
		// A running pass is exactly what any armed retry wanted; if this one
		// fails too, its catch arms a fresh timer at the new backoff.
		this.clearCatchupRetryTimer();
		// Which read the pass is on, so a failure names its culprit instead of
		// logging an anonymous {} - "delta@61 timed out" is diagnosable from a
		// field capture, "error: {}" is not.
		let step = "state";
		let laying: number | undefined;
		// Set once two reads in a row never came down the channel and the
		// network brought both quickly around it: the rest of this pass reads
		// around the channel too, and the channel is cycled once the walk is
		// done (see the walk below).
		let aroundChannel = false;
		try {
			// A bounded number of rounds: each round re-reads the pointer, so a
			// room advancing while we walk simply extends the walk. Two rounds
			// with no progress means something upstream is missing - report
			// false, never loop.
			for (let round = 0; round < 50; round++) {
				// stop() can land mid-walk (teardown, league switch). Every write
				// after it would target whatever league loads NEXT - abort here,
				// not just at entry.
				if (this.stopped) {
					return false;
				}
				step = "state";
				// Round 0 can run on the state the live listener just delivered -
				// fresher than any cache and immune to a wedged read path. With
				// none, the cloud is asked: a sim goes ahead on the strength of
				// this (catchUpWait.ts). Later rounds look at what the listener has
				// heard since (the room may have moved while we walked).
				const state =
					round === 0 && hintState && hintState.version >= this.roomVersion
						? hintState
						: round === 0
							? await this.askHead(CATCHUP_READ_TIMEOUT_MS)
							: await withTimeout(
									this.transport.fetchRoomV2State({ listened: true }),
									CATCHUP_READ_TIMEOUT_MS,
								);
				if (!state) {
					return false;
				}
				this.roomState = state;
				this.roomVersion = Math.max(this.roomVersion, state.version);

				const marker = await readAppliedVersion();
				const applied =
					this.takenUnsaved >= state.version ? state.version : marker;
				this.appliedMirror = applied;

				// A real walk (several versions, or a checkpoint restore) is worth
				// showing in the header; the ordinary one-version live apply is not.
				if (state.version - applied > 3) {
					this.reportCatchUpProgress(applied, state.version);
				}

				// A discarded stale advance leaves local records the chain never
				// carried. The delta walk can't remove those (deltas only add), so
				// recovery is a forced checkpoint restore: snap the whole database
				// back to a state the chain vouches for, then walk the tail.
				if (this.mustRecoverFromCheckpoint) {
					if (
						state.checkpointVersion === undefined ||
						state.checkpointChunkCount === undefined ||
						!this.transport.fetchV2Checkpoint
					) {
						// No checkpoint to snap back to. This device may be holding
						// records the chain will never carry and there is nothing here
						// that can remove them - the delta walk only adds. Logged, not
						// toasted: rooms run without checkpoints (auto-publish is off),
						// so this is reached by every dropped stale single game, and a
						// popup telling a device that is in fact fine that it "could not
						// be re-synced" was read, correctly, as false.
						syncDebugLog("v2:recovery-no-checkpoint", {
							applied,
							roomVersion: state.version,
						});
						console.error(
							"[sync] Recovery needed but the room has no checkpoint. This device may be holding records the room does not have; check Multiplayer > Sync for unsent days.",
						);
						this.mustRecoverFromCheckpoint = false;
					} else {
						step = `checkpoint@${state.checkpointVersion}`;
						const serialized = await withTimeout(
							this.transport.fetchV2Checkpoint(
								state.checkpointVersion,
								state.checkpointChunkCount,
								state.checkpointGeneration,
							),
							CATCHUP_READ_TIMEOUT_MS,
						);
						if (serialized === undefined) {
							return false;
						}
						const payload = deserializeChangeset(
							await decompressSerialized(serialized),
						);
						await this.restoreCheckpoint(payload, state.checkpointVersion);
						this.mustRecoverFromCheckpoint = false;
						syncDebugLog("v2:recovered-from-checkpoint", {
							checkpointVersion: state.checkpointVersion,
						});
						await this.afterRemoteApply("checkpoint");
						continue;
					}
				}

				const plan = catchUpPlan(applied, state);

				if (plan.type === "caught-up") {
					this.resetCatchupFailureTracking();
					this.wedgeRemedyCount = 0;
					this.notifiedFailingStep = undefined;
					this.clearCatchUpProgress();
					return true;
				}

				if (plan.type === "checkpoint-then-deltas") {
					if (
						state.checkpointChunkCount === undefined ||
						!this.transport.fetchV2Checkpoint
					) {
						return false;
					}
					// A restore is the single most expensive thing a device can do:
					// download, decompress and parse the whole league. Retrying that
					// on every health tick is how a REFUSED restore (a checkpoint
					// this device will never accept) turned into a full-league parse
					// every five seconds until the phone ran out of memory. One
					// attempt per checkpoint per backoff window; a genuinely
					// transient failure still gets retried, just not instantly.
					const attemptKey = `${plan.checkpointVersion}:${state.checkpointGeneration ?? ""}`;
					if (
						this.lastCheckpointAttempt?.key === attemptKey &&
						Date.now() - this.lastCheckpointAttempt.at <
							CHECKPOINT_RESTORE_RETRY_MS
					) {
						syncDebugLog("v2:checkpoint-restore-backoff", {
							version: plan.checkpointVersion,
						});
						return false;
					}
					this.lastCheckpointAttempt = { key: attemptKey, at: Date.now() };
					step = `checkpoint@${plan.checkpointVersion}`;
					const serialized = await withTimeout(
						this.transport.fetchV2Checkpoint(
							plan.checkpointVersion,
							state.checkpointChunkCount,
							state.checkpointGeneration,
						),
						CATCHUP_READ_TIMEOUT_MS,
					);
					if (serialized === undefined) {
						return false;
					}
					const payload = deserializeChangeset(
						await decompressSerialized(serialized),
					);
					// Validated inside (and refused with the local league untouched
					// if the payload is not a playable league).
					await this.restoreCheckpoint(payload, plan.checkpointVersion);
					await this.afterRemoteApply("checkpoint");
					continue;
				}

				// Deltas, APPLIED in order - but FETCHED ahead. Applying strictly
				// serially is the entire protocol (decideApply admits exactly N+1);
				// fetching has no such constraint, because a committed delta is
				// immutable. The old walk awaited fetch, then apply, then repaint,
				// then the next fetch, so the network sat idle during every apply
				// and a 50-version walk was 50 round trips laid end to end - a field
				// log clocked it at ~2s per version with the apply itself under
				// 300ms. Now a small window of upcoming deltas is always in flight
				// while the current one applies.
				//
				// The window is deliberately modest: the same log showed the
				// Firestore channel stalling outright about every eighth serial
				// read, and the last thing a wedgy channel needs is a burst of
				// unbounded parallel reads. And while reads are coming back slowly
				// (see slowReads) it is one ahead, not four.
				//
				// Nothing about admission changes. A prefetch that fails or times
				// out resolves undefined, the walk stops at that version exactly as
				// it did when the direct fetch failed, and the next pass re-plans
				// from the marker. Abandoned prefetches are plain reads.
				let progressed = false;
				const prefetched = new Map<
					number,
					Promise<
						| {
								serialized: string;
								authorId: string;
								action: string;
								at: number;
						  }
						| { prefetchError: Error }
						| undefined
					>
				>();
				const PREFETCH_AHEAD = 4;
				// How long each read that came back took, from when it was sent.
				const readMs = new Map<number, number>();
				// The versions whose read has come back with the version (see the
				// run below).
				const landed = new Set<number>();
				// Each payload unpacked as soon as it lands, while the versions
				// before it are still being written - not afterwards, in line, with
				// nothing else going on: a sim day is hundreds of records to
				// decompress and parse. (A payload that fails to unpack fails when
				// its turn comes, exactly as it did when unpacked then.)
				const decoded = new Map<number, Promise<Changeset>>();
				const decodeAhead = (version: number, serialized: string) => {
					if (!decoded.has(version)) {
						const promise = decodeDelta(serialized);
						promise.catch(() => {});
						decoded.set(version, promise);
					}
				};
				// Where the walk's time goes, for the summary at the end of it.
				const spent = {
					versions: 0,
					waitMs: 0,
					decodeMs: 0,
					applyMs: 0,
					afterMs: 0,
				};
				const walkStartedAt = Date.now();
				const fetchDelta = (version: number) => {
					// The head version's payload rides inline on the pointer doc when
					// small (most interactive edits). Using it needs no read at all -
					// which is why a roster move now lands the moment the pointer
					// push arrives, even when chunk reads are hanging.
					if (version === state.version && state.inlineDelta !== undefined) {
						landed.add(version);
						return Promise.resolve({
							serialized: state.inlineDelta,
							authorId: state.authorId,
							action: state.action ?? "?",
							at: state.at,
						});
					}
					if (!this.transport.fetchV2Delta) {
						return Promise.resolve(undefined);
					}
					const viaChannel = this.transport.fetchV2Delta.bind(this.transport);
					const direct = aroundChannel
						? this.transport.fetchV2DeltaDirect?.bind(this.transport)
						: undefined;
					const sentAt = Date.now();
					return withTimeout(
						direct
							? // Around the channel; through it after all if that brings
								// nothing.
								direct(version).then(
									(value) => value ?? viaChannel(version),
									() => viaChannel(version),
								)
							: viaChannel(version),
						CATCHUP_READ_TIMEOUT_MS,
					).then(
						(value) => {
							readMs.set(version, Date.now() - sentAt);
							if (value) {
								landed.add(version);
								decodeAhead(version, value.serialized);
							}
							return value;
						},
						(error) => {
							// Resolved, never rejected: a prefetch nobody has awaited yet
							// must not become an unhandled rejection when the walk aborts
							// on an earlier version. The error itself is KEPT, not
							// swallowed - the walk rethrows it when this version's turn
							// comes, because the catch block below is where the failure
							// streak, the timed-out-read wedge signature and the
							// network-cycle remedy all live. A timeout that quietly became
							// "delta missing" would starve all three.
							return { prefetchError: error as Error };
						},
					);
				};
				const prefetch = (version: number) => {
					let promise = prefetched.get(version);
					if (!promise) {
						promise = fetchDelta(version);
						prefetched.set(version, promise);
					}
					return promise;
				};
				// A walk of more than one version paints once at the end instead of
				// once per version. Each repaint is awaited before the next version
				// can even be fetched, so 150 of them both stutter the UI and stretch
				// the walk - to produce 149 screens nobody sees. A single-version pass
				// (an ordinary live delta) is deliberately left exactly as it was.
				const coalesce = plan.versions.length > 1;
				if (coalesce) {
					beginCoalescedRefresh();
				}
				// The versions laid on the run so far, not written yet
				// (applyVersion.ts: a run goes to disk as one transaction, each
				// record once). Versions keep joining it while the next one is
				// already here; before the walk waits on a read, and at the end,
				// it is written, and then each of its versions is counted applied
				// as before.
				let run: VersionRun | undefined;
				let runQueued = 0;
				type RunVersion = {
					version: number;
					delta: {
						serialized: string;
						authorId: string;
						action: string;
						at: number;
					};
					changeset: Changeset;
				};
				let runVersions: RunVersion[] = [];
				const openRunHere = async () => {
					runQueued = this.queued;
					return openRun(
						{
							entries: await this.pendingEntries(),
							save: (entry) => this.updatePending(entry),
							takeBack: (entry, version) => this.takeBackMove(entry, version),
							takenBack: (move) => this.moveTakenBack(move),
							schoolTaken,
						},
						this.whatFitsThrough,
					);
				};
				const commitStaged = async () => {
					let open = run;
					let versions = runVersions;
					run = undefined;
					runVersions = [];
					if (!open) {
						return;
					}
					const commitStartedAt = Date.now();
					// Between this device's own edits (editTurns.ts). One queued
					// since the run was opened isn't under it yet, and another walk
					// may have written some of it: then it is laid again.
					await landBetweenEdits(async () => {
						const here = await readAppliedVersion();
						if (
							runQueued !== this.queued ||
							versions[0]?.version !== here + 1
						) {
							versions = versions.filter(({ version }) => version > here);
							const again = await openRunHere();
							for (const staged of versions) {
								staged.changeset = await decodeDelta(staged.delta.serialized);
								await stageVersion(again, {
									version: staged.version,
									authorId: staged.delta.authorId,
									action: staged.delta.action,
									changeset: staged.changeset,
									at: staged.delta.at,
								});
							}
							open = again;
							progressed ||= here > applied;
							this.appliedMirror = Math.max(this.appliedMirror, here);
						}
						await commitRun(open!);
					});
					spent.applyMs += Date.now() - commitStartedAt;
					// What a move of ours was taken back to is on the screen too.
					if (open.restored.length > 0 && versions.length > 0) {
						const last = versions.at(-1)!;
						last.changeset = {
							changes: [
								...last.changeset.changes,
								...open.restored,
							] as Changeset["changes"],
						};
					}
					for (const [i, { version, delta, changeset }] of versions.entries()) {
						this.noteVersion({
							version,
							authorId: delta.authorId,
							action: delta.action,
							at: delta.at,
							records: changeset.changes.length,
							attrs: changeset.changes
								.filter((c) => c.store === "gameAttributes")
								.map((c) => String(c.id)),
						});
						this.appliedMirror = Math.max(this.appliedMirror, version);
						progressed = true;
						// A delta that applied is proof the connection works, so the
						// failure streak starts over. Without this the streak only ever
						// reset on reaching the head, which meant a device walking a big
						// gap over a patchy link accumulated failures across passes that
						// were each mostly SUCCESSFUL - fifty versions applied and one
						// read lost still counted as a pass that failed. The streak then
						// only went up, which is how the retry cadence and the network
						// cycling both ended up permanently in their most aggressive
						// state on the device that could least afford it.
						this.resetCatchupFailureTracking();
						this.wedgeRemedyCount = 0;
						this.lastRemoteApplyAt = Date.now();
						if (this.catchUpPillShown) {
							await this.noteCatchUpBeat(delta.action, changeset);
							this.reportCatchUpProgress(this.appliedMirror, this.roomVersion);
						}
						const afterStartedAt = Date.now();
						// (A rewind can touch everything, and is no phase to be taken to
						// the page of: a restore, once it's all here.)
						if (delta.action !== REWIND_ACTION) {
							await this.afterRemoteApply(changeset);
						} else if (versions[i + 1]?.delta.action !== REWIND_ACTION) {
							await this.afterRemoteApply("checkpoint");
						}
						spent.afterMs += Date.now() - afterStartedAt;
					}
				};
				try {
					for (const [i, version] of plan.versions.entries()) {
						step = `delta@${version}`;
						laying = version;
						// Not here yet: what the run holds is written before waiting.
						if (!landed.has(version)) {
							await commitStaged();
						}
						const reach = this.slowReads ? 1 : PREFETCH_AHEAD;
						for (
							let ahead = i;
							ahead < plan.versions.length && ahead <= i + reach;
							ahead++
						) {
							prefetch(plan.versions[ahead]!);
						}
						let rescueSent = false;
						let rescuedMs: number | undefined;
						const waitStartedAt = Date.now();
						const fetched = await this.rescueStalled(
							prefetch(version),
							version,
							(value) => value !== undefined && "prefetchError" in value,
							{
								started: () => {
									rescueSent = true;
								},
								rescued: (ms) => {
									rescuedMs = ms;
								},
							},
						);
						prefetched.delete(version);
						if (rescueSent) {
							this.slowReads = true;
						} else if ((readMs.get(version) ?? Infinity) < FAST_READ_MS) {
							this.slowReads = false;
						}
						if (fetched && "prefetchError" in fetched) {
							// Rethrown here so a timed-out read still lands in the catch
							// block exactly as it did when the fetch was awaited inline.
							throw fetched.prefetchError;
						}
						const delta = fetched;
						if (!delta) {
							syncDebugLog("v2:delta-missing", { version });
							await this.askIfGone(version);
							if (this.versionGone !== undefined) {
								return false;
							}
							throw new Error(`Version ${version} couldn't be read`);
						}
						// One of this device's own, still queued here: its answer was
						// lost (or the app closed before it came). It is in the room
						// - this is it - and goes off the queue rather than up again
						// (12-21: a day of free agency published twice so).
						if (delta.authorId === this.transport.clientId) {
							for (const entry of await this.pendingEntries()) {
								if (
									entry.sent?.version === version &&
									entry.sent.at === delta.at
								) {
									const left = await this.landedEntry(entry);
									if (run) {
										landedInRoom(run, entry.id, left);
									}
								}
							}
						}
						const waitMs = Date.now() - waitStartedAt;
						const decodeStartedAt = Date.now();
						const changeset = await (decoded.get(version) ??
							decodeDelta(delta.serialized));
						decoded.delete(version);
						const decodeMs = Date.now() - decodeStartedAt;
						const applyStartedAt = Date.now();
						let outcome: Awaited<ReturnType<typeof stageVersion>>;
						try {
							// Our own waiting changes, laid over what arrives.
							run ??= await openRunHere();
							outcome = await stageVersion(
								run,
								{
									version,
									authorId: delta.authorId,
									action: delta.action,
									changeset,
									at: delta.at,
								},
								{ waitMs, readMs: readMs.get(version), decodeMs },
							);
						} catch (error) {
							// The versions before it are written; this one fails as
							// it always has.
							await commitStaged();
							throw error;
						}
						spent.versions += 1;
						spent.waitMs += waitMs;
						spent.decodeMs += decodeMs;
						spent.applyMs += Date.now() - applyStartedAt;
						if (outcome === "gap") {
							// The marker moved backwards relative to the plan - only possible
							// if a checkpoint restore is needed after all. Re-plan.
							await commitStaged();
							break;
						}
						runVersions.push({ version, delta, changeset });
						const next = plan.versions[i + 1];
						if (
							next === undefined ||
							!landed.has(next) ||
							run!.versions.length >= RUN_MAX_VERSIONS ||
							run!.records >= RUN_MAX_RECORDS
						) {
							await commitStaged();
						}
						const rescuedTwice = this.lastReadRescued;
						if (rescuedMs !== undefined) {
							this.lastReadRescued = true;
						} else if (readMs.has(version)) {
							this.lastReadRescued = false;
						}
						if (
							!aroundChannel &&
							rescuedMs !== undefined &&
							rescuedTwice &&
							rescuedMs <= this.readRescueQuickMs
						) {
							// Two reads in a row the channel never delivered, and the
							// network brought this one quickly around it: the channel is
							// what is stuck. (After just one, the next read is rescued
							// sooner instead.) The rest of the walk is read around it,
							// and the channel is cycled once the walk is done. Cycling
							// it here stopped the walk for the cycle and its settle,
							// and the new channel stuck again a few dozen versions on:
							// the owner's capture (2026-11-17), 142 versions in 29s, 13
							// of them spent on two stalls like this, while the reads
							// around the channel took 0.15-0.6s.
							aroundChannel = true;
							// What is still queued on the channel is read again around
							// it.
							for (const queued of prefetched.keys()) {
								if (queued > version && !readMs.has(queued)) {
									prefetched.delete(queued);
								}
							}
						}
					}
				} finally {
					// Runs on every exit - the delta-missing return, the gap break,
					// and a throw - so a walk can never leave the UI banked and
					// frozen on the state it started from. (And a run still open
					// is written: its versions are good.)
					if (run) {
						try {
							await commitStaged();
						} catch (error) {
							syncDebugLog("v2:run-commit-failed", { error: String(error) });
						}
					}
					if (coalesce) {
						endCoalescedRefresh();
					}
					// Where a walk of any length spent its time - waiting on reads,
					// unpacking, writing, refreshing - so a capture says which one
					// to make faster.
					if (spent.versions > 1) {
						syncDebugLog("v2:walk-summary", {
							...spent,
							ms: Date.now() - walkStartedAt,
							planned: plan.versions.length,
						});
					}
				}
				// A walk read around a stuck channel: the channel is cycled now,
				// for the live listener and the reads after this walk - the same
				// cycle a timed-out read gets, minus the wait for the timeout. The
				// settle timer's pass carries on from here if the room moved on.
				if (aroundChannel) {
					aroundChannel = false;
					this.lastCatchupFailureWasTimeout = true;
					if (await this.maybeCycleNetwork("catchup")) {
						if (this.appliedMirror >= this.roomVersion) {
							// (The walk got through: a wedge after this is a new one.)
							this.wedgeRemedyCount = 0;
							this.notifiedFailingStep = undefined;
							this.clearCatchUpProgress();
							return true;
						}
						return false;
					}
					this.lastCatchupFailureWasTimeout = false;
				}
				if (!progressed) {
					return false;
				}
				// The walk consumed everything the pointer said exists. Declaring
				// success here (instead of one more confirming pointer read) is what
				// lets a hint-fed pass finish with ZERO reads; if the room moved
				// mid-walk, the listener/probe delivers the newer pointer and the
				// next pass handles it.
				if (this.appliedMirror >= this.roomVersion) {
					this.resetCatchupFailureTracking();
					this.wedgeRemedyCount = 0;
					this.notifiedFailingStep = undefined;
					this.clearCatchUpProgress();
					return true;
				}
			}
			return false;
		} catch (error) {
			if (error instanceof NewerAppNeededError) {
				// Not a failure to retry: this build can't read the room any more.
				this.needsNewerApp = error.format;
				syncDebugLog("v2:needs-newer-app", { format: error.format, step });
				this.clearCatchUpProgress();
				void toUI("syncNeedsNewerApp", []).catch(() => {});
				return false;
			}
			if (
				error instanceof PatchMismatchError &&
				laying !== undefined &&
				laying > (this.whatFitsThrough ?? 0)
			) {
				await this.mendMisfit(laying, error);
				return await this.doCatchUp();
			}
			syncDebugLog("v2:catchup-failed", { error: String(error), step });
			// A TIMED-OUT read is the wedge signature (the pointer push worked, the
			// read hangs). It used to count DOUBLE on the streak so the cycle would
			// fire after one timeout - but the streak also indexes the backoff
			// ladder, so the double-count raced two timeouts to the 15-second rung
			// and lengthened exactly the stalls it meant to cut. The wedge signal is
			// now its own flag; the streak counts failures honestly.
			this.catchupFailureStreak += 1;
			this.lastCatchupFailureWasTimeout = String(error).includes("Timed out");
			if (this.lastCatchupFailureWasTimeout) {
				this.slowReads = true;
			}
			if (step === this.lastFailedCatchupStep) {
				this.sameStepFailureCount += 1;
			} else {
				this.lastFailedCatchupStep = step;
				this.sameStepFailureCount = 1;
			}
			this.lastCatchupFailureAt = Date.now();
			// Repeated identical failures deserve one honest line to the user -
			// the retrying is automatic, but silence while stuck reads as broken.
			// (With the old double-counting a pure-timeout streak went 2, 4, 6 and
			// this === 3 never fired at all; counting honestly makes it mean what
			// it says: the third consecutive failure.)
			if (
				this.catchupFailureStreak === 3 &&
				this.notifiedFailingStep !== step
			) {
				this.notifiedFailingStep = step;
				try {
					logEvent({
						type: "error",
						text: "Having trouble loading the league's shared data. Retrying automatically.",
						saveToDb: false,
						persistent: true,
					});
				} catch {
					// UI notice only.
				}
			}
			// The user is behind and fetches are failing - the one moment they
			// most need the header to say "working on it" instead of nothing.
			if (this.roomVersion > this.appliedMirror) {
				this.reportCatchUpProgress(this.appliedMirror, this.roomVersion);
			}
			// A cycle schedules its own follow-up (the settle timer). A failure
			// that did NOT cycle used to wait on an external trigger - a pointer
			// push riding the same wedged channel that just failed - which is how
			// a field capture showed 18 seconds of dead air on a delta the next
			// pass applied in 130ms. Arm our own retry at backoff expiry instead.
			const cycled = await this.maybeCycleNetwork("catchup");
			if (!cycled) {
				this.scheduleCatchupRetry();
			}
			return false;
		} finally {
			this.catchingUp = false;
		}
	}

	// After remote state landed: run the SAME receiver-side refresh the v1
	// apply path runs - g reload, season cache refill, phase text, Play menu,
	// status line, phase redirect, score ticker, realtimeUpdate. Skipping any
	// of it leaves a follower's screen frozen on the old world even though its
	// database moved (the original v2 field bug: the phase flipped in data but
	// the device sat on the Draft Lottery page until a manual refresh).
	// Failure is cosmetic, never a reason to fail the apply that committed.
	private async afterRemoteApply(changeset: Changeset | "checkpoint") {
		try {
			if (changeset === "checkpoint") {
				// A full-state restore touched everything; refresh everything. No
				// redirect - yanking someone to a phase landing page mid-recovery
				// is a surprise, not a continuation.
				await refreshAfterApply({
					touchedSeason: true,
					touchedGameAttributes: true,
					touchedGames: true,
					touchedPhase: true,
					touchedStatus: true,
					touchedStores: new Set([
						"draftLotteryResults",
						"teams",
						"allStars",
						"scheduledEvents",
					]),
					refreshUI: true,
					sweepGames: false,
					redirect: false,
				});
				if ((await dropPlayedScheduleRows()) > 0) {
					await toUI("realtimeUpdate", [["gameSim"]]);
				}
			} else {
				// A league-mate's live game among these: hold the paint before
				// the refresh below can show its result.
				await noticeLiveResults(changeset);
				const summary = summarizeChangesetForRefresh(changeset);
				if (summary.touchedGames) {
					await dropPlayedScheduleRows();
				}
				await refreshAfterApply({
					...summary,
					refreshUI: true,
					// v2 applies are atomic - stranded days cannot exist.
					sweepGames: false,
					redirect: true,
				});
			}
			this.onRemoteApplied?.(changeset);
		} catch {
			// The next navigation shows the applied state regardless.
		}
	}

	// ---- A claimed ready-up step's writes, held till the room takes it ------
	// (stepHold.ts)

	// The step is this device's (its claim was just granted) and is about to
	// run: from here until the room takes what it publishes, nothing of the
	// league in memory is saved, nothing from the room is applied under it,
	// and every change queued is the step's.
	beginStepHold(stageKey: string, step: number): StepHold {
		const hold = beginHold(this.code ?? "", stageKey, step);
		syncDebugLog("v2:step-hold", { stageKey, step, hold: hold.id });
		return hold;
	}

	// A GM's own change, made here while the step was still running. It goes up
	// with the step's (afterAction.ts), and its call has already said yes: if the
	// room turns the step down, the GM is told.
	askedMidStep(): void {
		const hold = currentStepHold(this.code ?? "");
		if (hold) {
			hold.asked = true;
		}
	}

	// The step has finished running here (whatever way): its last writes are
	// in. The hold ends once the room has all of it, or has turned it down.
	stepHoldRan(): void {
		const hold = currentStepHold(this.code ?? "");
		if (!hold) {
			return;
		}
		hold.running = false;
		void this.settleStepHold();
		// Its queued versions go up now if they haven't.
		void this.drainOutbox();
	}

	// How the step's hold ended, waiting at most `ms`: "pending" if it hasn't.
	awaitStepHold(of: StepHold | undefined, ms: number): Promise<StepHoldResult> {
		return awaitHold(of, ms);
	}

	// The room turned the step down: none of it goes up, and once it has
	// stopped running here the league is read back from the database.
	private async doomStepHold(hold: StepHold, reason: string): Promise<void> {
		if (hold.doomed === undefined) {
			hold.doomed = reason;
			syncDebugLog("v2:step-turned-down", {
				stageKey: hold.stageKey,
				step: hold.step,
				reason,
			});
		}
		await this.dropHeldEntries(hold.id);
		void this.settleStepHold();
	}

	private async dropHeldEntries(holdId: string): Promise<number> {
		let dropped = 0;
		for (const entry of await this.pendingEntries()) {
			if (entry.heldFor === holdId) {
				await this.removePending(entry.id);
				await this.takeNotifications(entry.id);
				dropped += 1;
				// (What a GM did meanwhile was done to the league as the step left
				// it, and goes with it.)
				const changeId = changeIdOf(entry.id);
				if (this.askedInHold.delete(changeId)) {
					this.sayTurnedDown(changeId, GONE_WITH_STEP);
				}
			}
		}
		return dropped;
	}

	// The room has gone on from where the step began, so it can't take it any
	// more: said by whatever finds that out first. The step's own version does
	// when it goes up - but something else may be ahead of it in line, or
	// another device may have taken the step over, and then it never got there.
	// Nothing is applied under a step, so the device stayed where it was, for
	// good (12-28, a test draft: a lineup changed in the second its phone
	// started the next pick, and a league mate's change in first).
	private async stepOvertaken(): Promise<boolean> {
		const hold = currentStepHold(this.code ?? "");
		if (!hold || hold.settling) {
			return false;
		}
		const applied = Math.max(
			await readAppliedVersion(),
			hold.accepted ?? 0,
			this.takenUnsaved,
		);
		if (applied >= this.roomVersion) {
			return false;
		}
		await this.doomStepHold(hold, "room-moved");
		return true;
	}

	private async settleStepHold(): Promise<void> {
		const hold = currentStepHold(this.code ?? "");
		if (!hold || hold.running || hold.settling) {
			return;
		}
		let pending: Omit<ChangesetEntry, "seq">[];
		try {
			pending = await this.pendingEntries();
		} catch {
			return;
		}
		if (
			currentStepHold(this.code ?? "") !== hold ||
			hold.running ||
			hold.settling ||
			(hold.doomed === undefined &&
				pending.some((entry) => entry.heldFor === hold.id))
		) {
			return;
		}
		hold.settling = true;
		if (hold.doomed !== undefined) {
			await this.revertStepHold(hold);
			return;
		}
		// All of it is the room's: saved now, and only then the marker moved
		// to it - a database whose marker is past what it holds is a device
		// that never gets that version again.
		idb.cache.releaseWrites();
		let saved = false;
		try {
			saved = await idb.cache.flush();
			if (saved && hold.accepted !== undefined) {
				const marker = await readAppliedVersion();
				if (hold.accepted > marker) {
					await this.writeMarker(hold.accepted);
				}
			}
		} catch (error) {
			// What is in memory is the room's; the periodic flush saves it, and
			// with the marker left behind, the next catch-up applies the same
			// versions over it again - the same records.
			syncDebugLog("v2:step-save-failed", { error: String(error) });
		}
		if (saved) {
			try {
				// A refill the step asked for while nothing was saved.
				await idb.cache.fillHeldBack();
			} catch (error) {
				syncDebugLog("v2:step-refill-failed", { error: String(error) });
			}
		}
		syncDebugLog("v2:step-saved", {
			stageKey: hold.stageKey,
			step: hold.step,
			version: hold.accepted,
			saved,
		});
		this.askedInHold.clear();
		endHold(hold, hold.accepted === undefined ? "none" : "accepted");
		void this.catchUp();
	}

	// The league in memory as the database has it: without whatever isn't in line
	// for the room (none of it is saved till it is: savesWait in db/Cache.ts).
	private async readBack(): Promise<void> {
		changeTracker.reset();
		idb.cache.releaseWrites();
		idb.cache.discardForRestore();
		// (Its own season: a phase change that broke off can have begun the next.)
		const season = await idb.league.get("gameAttributes", "season");
		await idb.cache.fill(season?.value);
		// What is in line may not have been saved yet, and is put back. What the
		// room took meanwhile comes back from there.
		this.takenUnsaved = 0;
		for (const entry of await this.pendingEntries()) {
			await layWaiting(entry);
		}
		await league.loadGameAttributes();
		this.appliedMirror = await readAppliedVersion();
	}

	// A sim or a phase change broke off with an error: the half it had done is
	// dropped, so that nobody gets it and it can be done again. (It used to go
	// up with whatever was sent next: a new phase begun, its players' contracts
	// run out, and the league still in the phase before.)
	async dropUnsent(what: string): Promise<void> {
		const hold = currentStepHold(this.code ?? "");
		if (hold) {
			// (Read back once the step has stopped running.)
			await this.doomStepHold(hold, "failed");
			return;
		}
		if (changeTracker.size() === 0 || !checkApplyGuard()) {
			return;
		}
		syncDebugLog("v2:unsent-dropped", { what, records: changeTracker.size() });
		await landBetweenEdits(() => this.readBack());
		await this.afterRemoteApply("checkpoint");
		void this.catchUp().then(() => this.drainOutbox());
	}

	// Back to the league as the database has it - as it was before the step,
	// and as the room has it but for what the room has since moved on by,
	// which the catch-up then brings.
	private async revertStepHold(hold: StepHold): Promise<void> {
		this.revertingStep = true;
		try {
			await landBetweenEdits(async () => {
				await this.dropHeldEntries(hold.id);
				await this.readBack();
			});
			syncDebugLog("v2:step-dropped", {
				stageKey: hold.stageKey,
				step: hold.step,
				reason: hold.doomed,
				applied: this.appliedMirror,
			});
		} catch (error) {
			syncDebugLog("v2:step-drop-failed", { error: String(error) });
		} finally {
			this.revertingStep = false;
		}
		this.askedInHold.clear();
		endHold(hold, "discarded");
		if (hold.asked) {
			this.sayTurnedDown(hold.id, GONE_WITH_STEP);
		}
		await this.afterRemoteApply("checkpoint");
		void this.catchUp().then(() => this.drainOutbox());
	}

	// What an earlier start of the game on this device left queued. A step
	// it held was never saved: dropped (stepHold.ts). Anything else may have
	// been in that copy's memory only, too - its save comes after its upload -
	// so its records are put in this league before it goes up: a version
	// published over a database that never had it is a device that never
	// gets it. Under whatever this start has queued by now.
	private async settleEarlierRuns(): Promise<void> {
		const run = syncRunId();
		const hold = currentStepHold(this.code ?? "");
		let dropped = 0;
		let restored = 0;
		const applied = await readAppliedVersion();
		const waiting =
			this.code === undefined
				? [...this.memoryQueue]
				: await outbox.pending(this.code);
		const since = waiting.filter(
			(entry) =>
				entry.queuedBy === run &&
				entry.takenBackAt === undefined &&
				(entry.heldFor === undefined || entry.heldFor === hold?.id),
		);
		for (const entry of waiting) {
			// A move taken back as the app was closed: over, if the version it
			// lost to was written, and still waiting if it wasn't.
			if (entry.takenBackAt !== undefined) {
				if (entry.takenBackAt <= applied) {
					await this.removePending(entry.id);
					await this.takeNotifications(entry.id);
					dropped += 1;
					continue;
				}
				delete entry.takenBackAt;
				await this.updatePending(entry);
			}
			if (entry.queuedBy === run) {
				// This copy's own, but held for a hold that is over (a league
				// switched away from mid-step): never saved either.
				if (entry.heldFor !== undefined && entry.heldFor !== hold?.id) {
					await this.removePending(entry.id);
					await this.takeNotifications(entry.id);
					dropped += 1;
				}
				continue;
			}
			if (entry.heldFor !== undefined) {
				await this.removePending(entry.id);
				await this.takeNotifications(entry.id);
				dropped += 1;
				continue;
			}
			await layWaiting(entry, {
				entries: since,
				save: (other) => this.updatePending(other),
			});
			entry.queuedBy = run;
			await this.updatePending(entry);
			restored += 1;
		}
		if (dropped > 0 || restored > 0) {
			syncDebugLog("v2:earlier-run-queue", { dropped, restored });
		}
	}

	// A try at publishing this entry whose answer was lost may have landed:
	// the room's version it went for carries its exact stamp, from this
	// device. Then it is in the room already, and must never go up again.
	private async sentEntryLanded(
		entry: Omit<ChangesetEntry, "seq">,
		applied: number,
	): Promise<boolean> {
		const sent = entry.sent;
		if (
			sent === undefined ||
			sent.version <= applied ||
			sent.version > this.roomVersion
		) {
			return false;
		}
		let meta: { authorId: string; at: number } | undefined;
		if (this.roomState?.version === sent.version) {
			meta = this.roomState;
		} else if (this.transport.fetchV2Delta) {
			try {
				meta = await withTimeout(
					this.transport.fetchV2Delta(sent.version),
					this.publishTimeoutMs,
				);
			} catch {
				return false;
			}
		}
		return meta?.authorId === this.transport.clientId && meta.at === sent.at;
	}

	// One of ours, found in the room: off the queue, and what it announces
	// goes out now. If only its first part was sent, what is left of it is
	// given back, and waits on in its place.
	private async landedEntry(
		entry: Omit<ChangesetEntry, "seq">,
	): Promise<Omit<ChangesetEntry, "seq"> | undefined> {
		const part = entry.sent?.part;
		syncDebugLog("v2:sent-entry-landed", {
			action: entry.action,
			version: entry.sent?.version,
			part,
		});
		if (part !== undefined) {
			await this.shortenPending(
				entry,
				settingsLast(entry.changeset.changes).slice(part),
			);
			return entry;
		}
		await this.removePending(entry.id);
		const notifications = await this.takeNotifications(entry.id);
		for (const notification of notifications ?? []) {
			void this.publishNotification(notification).catch(() => {});
		}
	}

	// ---- Publishing: the ONE write path -------------------------------------

	// Same contract afterAction already speaks: durably queue, then drain.
	// Notifications ride with the entry and fire only on a confirmed commit.
	//
	// `turn` is afterAction's (editTurns.ts), told once the changes are in the
	// queue, or taken back: what is left is their way to the room.
	// `turnedDown`: a move of players the room had gone to somebody else
	// first. It is off this device again, and this is why (v2/moves.ts).
	async onLocalChangeset(
		changeset: Changeset & { before?: undefined },
		action: string,
		notifications?: SyncNotification[],
	): Promise<"confirmed" | "queued">;
	async onLocalChangeset(
		captured: CapturedChangeset,
		action: string,
		notifications?: SyncNotification[],
		turn?: QueueTurnHere,
	): Promise<"confirmed" | "queued" | { turnedDown: string }>;
	async onLocalChangeset(
		{ changes, before, undo, lost, was }: CapturedChangeset,
		action: string,
		notifications?: SyncNotification[],
		turn?: QueueTurnHere,
	): Promise<"confirmed" | "queued" | { turnedDown: string }> {
		if (changes.length === 0 || (await this.leftToServer())) {
			return "confirmed";
		}
		const changeset: Changeset = { changes };
		if (before !== undefined && lost !== undefined) {
			return {
				turnedDown: await this.takeBackNow(
					changes,
					{ before, undo },
					lost,
					action,
					turn,
				),
			};
		}
		const hold = currentStepHold(this.code ?? "");
		const entry: Omit<ChangesetEntry, "seq"> = {
			id: makeId(),
			authorId: this.transport.clientId,
			action,
			changeset,
			queuedBy: syncRunId(),
			...(hold ? { heldFor: hold.id } : {}),
		};
		// A big change is queued as its pieces, the results first (see
		// payloadParts.ts queuePieces). (From the start: one saved record has a
		// size limit too - the owner's 2026-11-30 capture, 5,842 replays refused
		// every few seconds, never queued, gone on reload.)
		const pieces = queuePieces(changeset.changes, this.pieceLimits);
		// (Not a held step's, which has nothing laid under it.)
		if (before !== undefined && hold === undefined) {
			entry.before = before;
			if (undo !== undefined) {
				entry.undo = undo;
			}
			this.movesAwaited.add(entry.id);
		} else if (was !== undefined && hold === undefined) {
			entry.was = was;
		} else if (turn?.asked && hold !== undefined) {
			this.askedInHold.add(entry.id);
			this.movesAwaited.add(entry.id);
		}
		const entries = pieceEntries(entry, pieces);
		if (pieces.length > 1) {
			syncDebugLog("v2:queue-cut", {
				action,
				records: changeset.changes.length,
				pieces: pieces.map((piece) => piece.changes.length),
			});
		}
		// The first of them is packed while the queue is being saved.
		this.packAhead(entries[0]!, packPiece(pieces[0]!, this.partLimit));
		if (this.code !== undefined) {
			await outbox.addAll(this.code, entries);
			if (notifications && notifications.length > 0) {
				await outbox.addNotifications(this.code, entry.id, notifications);
			}
		} else {
			this.memoryQueue.push(...entries);
			if (notifications && notifications.length > 0) {
				this.memoryNotifications.set(entry.id, notifications);
			}
		}
		this.queued += 1;
		turn?.onQueued();
		void this.reportPending();
		try {
			const drained = await this.drainOutbox();
			const turnedDown = this.movesTurnedDown.get(entry.id);
			return turnedDown !== undefined
				? { turnedDown }
				: drained
					? "confirmed"
					: "queued";
		} finally {
			this.movesAwaited.delete(entry.id);
			this.movesTurnedDown.delete(entry.id);
		}
	}

	// ---- A move or a sim the room got ahead of (v2/moves.ts) -----------------

	// Noted before the version it lost to is written.
	private async takeBackMove(
		entry: Omit<ChangesetEntry, "seq">,
		version: number,
	): Promise<void> {
		entry.takenBackAt = version;
		await this.updatePending(entry);
	}

	// That version is here, and what the move wrote is as the room has it: off
	// the queue, and the GM who made it is told.
	private async moveTakenBack({ entry, ...move }: TurnedDown): Promise<void> {
		const text = turnedDownText(move, teamName);
		syncDebugLog("v2:move-taken-back", {
			action: entry.action,
			version: entry.takenBackAt,
			lost: `${move.store}:${move.before?.pid ?? move.before?.dpid ?? move.now?.gid}`,
			to: move.now?.tid,
			records: entry.changeset.changes.length,
		});
		await this.removePending(entry.id);
		await this.takeNotifications(entry.id);
		this.simTakenBack(entry);
		if (move.more || isRosterSizesLabel(entry.action)) {
			return;
		}
		this.sayTurnedDown(changeIdOf(entry.id), text);
	}

	private sayTurnedDown(changeId: string, text: string) {
		if (this.movesAwaited.has(changeId)) {
			this.movesTurnedDown.set(changeId, text);
			return;
		}
		// Its call has long returned.
		try {
			logEvent({ type: "error", text, saveToDb: false, persistent: true });
		} catch {
			// UI notice only.
		}
	}

	// What it simmed is anybody's to sim again, and nothing of it is done.
	private simTakenBack({
		undo,
		action,
		changeset: { changes },
	}: Pick<ChangesetEntry, "undo" | "action" | "changeset">) {
		if (undo === undefined && !isSingleGameSimLabel(action)) {
			return;
		}
		changeTracker.simTakenBack();
		this.onSimTakenBack?.({
			gids: changes
				.filter(({ store, type }) => store === "games" && type === "put")
				.map(({ id }) => id as number),
			advance: isTimelineAdvanceLabel(action),
		});
	}

	// One that lost before it was even queued: a version that was written while
	// it was being made (changeTracker.land).
	private async takeBackNow(
		changes: SyncChange[],
		{
			before,
			undo,
		}: { before: Record<string, unknown> } & Pick<ChangesetEntry, "undo">,
		lost: string,
		action: string,
		turn: QueueTurnHere | undefined,
	): Promise<string> {
		const rows = changes.map((change): SyncChange => {
			const { store, id } = change;
			const row = rowBefore({ before, undo }, recordKey(store, id), change);
			return row
				? { store, id, type: "put", value: row }
				: { store, id, type: "delete" };
		});
		await (turn?.takeBack ?? landBetweenEdits)(async () => {
			await reapplyOwnChangesLocally(rows);
			this.simTakenBack({ undo, action, changeset: { changes } });
		});
		// (Before the screen is told: what it then loads may have its own turn to
		// take.)
		turn?.onQueued();
		syncDebugLog("v2:move-taken-back", { lost, action, queued: false });
		await this.afterRemoteApply({ changes: rows });
		const now = before[lost] as Record<string, any> | null;
		return turnedDownText(
			{ store: lost.split(":")[0]!, before: now, now },
			teamName,
		);
	}

	drainOutbox(): Promise<boolean> {
		this.drainChain = this.drainChain
			.catch(() => false)
			.then(() => this.doDrain());
		return this.drainChain;
	}

	private async pendingEntries(): Promise<Omit<ChangesetEntry, "seq">[]> {
		const entries =
			this.code === undefined
				? [...this.memoryQueue]
				: await outbox.pending(this.code);
		return entries.filter((entry) => !this.isTakenBack(entry));
	}

	// A move taken back whose leaving the queue failed: it is not in line.
	private isTakenBack(entry: Omit<ChangesetEntry, "seq">): boolean {
		return (
			entry.takenBackAt !== undefined && entry.takenBackAt <= this.appliedMirror
		);
	}

	private async pendingIds(): Promise<string[]> {
		if (this.code === undefined) {
			return this.memoryQueue.map((entry) => entry.id);
		}
		return outbox.pendingIds(this.code);
	}

	// One waiting entry as it is now, or undefined if it is off the queue.
	private async readPending(
		id: string,
	): Promise<Omit<ChangesetEntry, "seq"> | undefined> {
		// (Before the read: one rewritten while it is being read is read again.)
		const rewrites = this.rewrites.get(id) ?? 0;
		const entry =
			this.code === undefined
				? this.memoryQueue.find((e) => e.id === id)
				: await outbox.get(id);
		if (!entry || this.isTakenBack(entry)) {
			return undefined;
		}
		this.readAt.set(entry, rewrites);
		return entry;
	}

	// Whether this copy of a waiting entry is still what waits: a version
	// applied since it was read may have been laid under it (applyVersion's
	// resolveWrites).
	private isCurrent(entry: Omit<ChangesetEntry, "seq">): boolean {
		return this.readAt.get(entry) === (this.rewrites.get(entry.id) ?? 0);
	}

	async pendingUploadCount(): Promise<number> {
		if (this.code === undefined) {
			return this.memoryQueue.length;
		}
		return outbox.count(this.code);
	}

	// Whether a result of any of these games is waiting here to go up.
	async hasGameWaiting(gids: number[]): Promise<boolean> {
		return (await this.pendingEntries()).some(({ changeset }) =>
			changeset.changes.some(
				({ store, type, id }) =>
					store === "games" && type === "put" && gids.includes(id as number),
			),
		);
	}

	// Whether a change to any of these records (recordKey) is.
	async isWaitingOn(records: ReadonlySet<string>): Promise<boolean> {
		return (await this.pendingEntries()).some(({ changeset }) =>
			changeset.changes.some(({ store, id }) =>
				records.has(recordKey(store, id)),
			),
		);
	}

	private async reportPending() {
		try {
			this.onPendingChange?.(await this.pendingUploadCount());
		} catch {
			// Display only.
		}
	}

	// A waiting entry rewritten in place (a version laid under it).
	private async updatePending(entry: Omit<ChangesetEntry, "seq">) {
		this.rewrites.set(entry.id, (this.rewrites.get(entry.id) ?? 0) + 1);
		if (this.code === undefined) {
			this.memoryQueue = this.memoryQueue.map((e) =>
				e.id === entry.id ? entry : e,
			);
		} else {
			await outbox.update(entry);
		}
	}

	// The entry brought up to how it now waits in the queue. False: it is off
	// the queue. (Read back only when it was rewritten: it is megabytes.)
	private async refreshEntry(
		entry: Omit<ChangesetEntry, "seq">,
	): Promise<boolean> {
		if (this.isCurrent(entry)) {
			return true;
		}
		const fresh = await this.readPending(entry.id);
		if (!fresh) {
			return false;
		}
		entry.changeset = fresh.changeset;
		entry.takenBackAt = fresh.takenBackAt;
		this.readAt.set(entry, this.readAt.get(fresh)!);
		return true;
	}

	// The try about to be made at an entry, on record in the queue before it
	// goes: an answer lost on the way back can't make it go up twice
	// (sentEntryLanded).
	private async stampSent(
		entry: Omit<ChangesetEntry, "seq">,
		sent: NonNullable<ChangesetEntry["sent"]>,
	) {
		entry.sent = sent;
		if (this.code === undefined) {
			this.memoryQueue = this.memoryQueue.map((e) =>
				e.id === entry.id ? { ...e, sent } : e,
			);
		} else {
			await outbox.stampSent(this.code, entry.id, sent);
		}
	}

	// What is left of an entry whose first part is up, in its place.
	private async shortenPending(
		entry: Omit<ChangesetEntry, "seq">,
		rest: SyncChange[],
	) {
		const rewrites = (this.rewrites.get(entry.id) ?? 0) + 1;
		this.rewrites.set(entry.id, rewrites);
		entry.changeset = { changes: rest };
		entry.continues = true;
		// (Part of it is the room's: it can't be taken back any more.)
		delete entry.before;
		delete entry.undo;
		delete entry.was;
		delete entry.sent;
		this.readAt.set(entry, rewrites);
		if (this.code === undefined) {
			this.memoryQueue = this.memoryQueue.map((e) =>
				e.id === entry.id ? { ...entry } : e,
			);
		} else {
			await outbox.shorten(entry);
		}
	}

	// A waiting entry's payload, made before it is that entry's turn. Good only
	// while the entry stays as it was when this was made from it.
	private packAhead(
		entry: Omit<ChangesetEntry, "seq">,
		payload: Promise<string | undefined>,
	) {
		// (One that fails is made again, and fails, where it is needed.)
		const safe = payload.catch(() => undefined);
		this.packed.set(entry.id, {
			rewrites: this.rewrites.get(entry.id) ?? 0,
			payload: safe,
		});
		// (A queue that can't go up for now: only so many are kept.)
		if (this.packed.size > 4) {
			this.packed.delete(this.packed.keys().next().value!);
		}
	}

	// The next entry read, and packed, while the one before it goes up.
	private prepareNext(id: string | undefined) {
		if (id === undefined || this.nextUp?.id === id) {
			return;
		}
		const read = (async () => {
			const entry = await this.readPending(id);
			// (Its own copy of the changes is not touched before its turn.)
			if (entry?.cut && !this.packed.has(id)) {
				const { changes } = entry.changeset;
				const texts = changes.map(wireText);
				if (this.isCurrent(entry)) {
					this.packAhead(entry, packPiece({ changes, texts }, this.partLimit));
				}
			}
			return entry;
		})();
		// (Failing here, it is read again on its turn.)
		read.catch(() => {});
		this.nextUp = { id, read };
	}

	private async takeNext(
		id: string,
	): Promise<Omit<ChangesetEntry, "seq"> | undefined> {
		const next = this.nextUp;
		this.nextUp = undefined;
		if (next?.id === id) {
			const entry = await next.read.catch(() => undefined);
			if (entry && this.isCurrent(entry)) {
				return entry;
			}
		}
		return this.readPending(id);
	}

	// What goes up next of an entry: all of it, nearly always (payloadParts.ts).
	private async partOf(
		entry: Omit<ChangesetEntry, "seq">,
	): Promise<PayloadPart> {
		const { changes } = entry.changeset;
		const packed = this.packed.get(entry.id);
		if (
			packed &&
			this.isCurrent(entry) &&
			packed.rewrites === this.readAt.get(entry)
		) {
			const serialized = await packed.payload;
			if (serialized !== undefined) {
				return { serialized, changes, rest: [] };
			}
		}
		return firstPart(changes, this.partLimit);
	}

	// A change an earlier build queued, cut as it would be now, in its place.
	// The ids it waits under from here on, or undefined if it stays as it is.
	private async cutPending(
		entry: Omit<ChangesetEntry, "seq">,
	): Promise<string[] | undefined> {
		if (entry.cut) {
			return undefined;
		}
		const pieces = queuePieces(entry.changeset.changes, this.pieceLimits);
		if (pieces.length === 1) {
			return undefined;
		}
		const entries = pieceEntries(entry, pieces);
		this.rewrites.set(entry.id, (this.rewrites.get(entry.id) ?? 0) + 1);
		if (this.code === undefined) {
			this.memoryQueue = this.memoryQueue.flatMap((e) =>
				e.id === entry.id ? entries : [e],
			);
		} else {
			await outbox.replace(entry.id, entries);
		}
		syncDebugLog("v2:queue-cut", {
			action: entry.action,
			records: entry.changeset.changes.length,
			pieces: pieces.map((piece) => piece.changes.length),
		});
		return entries.map((piece) => piece.id);
	}

	// An entry the room will never have, off the queue with whatever else of
	// the same change still waits: a night's replays are nothing without the
	// night.
	private async dropChange(entry: Omit<ChangesetEntry, "seq">) {
		const changeId = changeIdOf(entry.id);
		for (const id of await this.pendingIds()) {
			if (changeIdOf(id) === changeId) {
				await this.removePending(id);
				await this.takeNotifications(id);
			}
		}
	}

	private async removePending(id: string) {
		this.rewrites.set(id, Infinity);
		this.packed.delete(id);
		if (this.code === undefined) {
			this.memoryQueue = this.memoryQueue.filter((e) => e.id !== id);
		} else {
			await outbox.remove(id);
		}
		void this.reportPending();
	}

	private async takeNotifications(
		id: string,
	): Promise<SyncNotification[] | undefined> {
		if (this.code === undefined) {
			const found = this.memoryNotifications.get(id);
			this.memoryNotifications.delete(id);
			return found;
		}
		return (await outbox.takeNotifications(id)) as
			| SyncNotification[]
			| undefined;
	}

	// A league with a server of its own is written by nobody else, and the room
	// wouldn't take it (server/rules.ts): whatever waits here from before that
	// goes nowhere.
	private async leftToServer(): Promise<boolean> {
		if (!this.authority?.server) {
			return false;
		}
		for (const id of await this.pendingIds()) {
			syncDebugLog("v2:dropped-server-league", { id });
			await this.removePending(id);
			await this.takeNotifications(id);
		}
		return true;
	}

	private async earlierRunsAreSettled(): Promise<boolean> {
		if (!this.earlierRunsSettled) {
			this.earlierRunsSettled = true;
			this.draining = true;
			try {
				await landBetweenEdits(() => this.settleEarlierRuns());
			} catch (error) {
				this.earlierRunsSettled = false;
				syncDebugLog("v2:settle-failed", { error: String(error) });
			} finally {
				this.draining = false;
			}
		}
		return this.earlierRunsSettled;
	}

	private async doDrain(): Promise<boolean> {
		if (this.stopped) {
			return false;
		}
		// Never touch the chain while the loaded league is not this session's
		// league (a switch mid-session, a zombie engine): publishing would read
		// the WRONG league's marker and could mint versions from it.
		if (!checkApplyGuard()) {
			return false;
		}
		if (await this.leftToServer()) {
			return true;
		}
		// (Whether or not anything may go up yet: a sim can hold that back for
		// minutes, and this device is without its own changes till then.)
		if (!(await this.earlierRunsAreSettled())) {
			return false;
		}
		// Just connected, connected again or awake again, this device doesn't know
		// yet whether the league is being simmed. (1-1: a player released on a
		// phone without a connection went up the moment it was back, and the month
		// a league mate was in the middle of simming, which had played him, was
		// taken back.)
		if (
			this.authorityUnsubscribe !== undefined &&
			this.awake.wokeAt() > this.authorityAskedAt
		) {
			this.awake.tick();
			this.subscribeAuthority();
		}
		const listening =
			this.authorityUnsubscribe !== undefined ||
			this.authorityRestartTimer !== undefined;
		if (listening && !(await this.waitForAuthoritySnapshot())) {
			return false;
		}
		// A follower does not publish into the middle of a sim (see
		// publishGuards.ts). The change is already made locally and durably
		// queued; the drain is kicked every few seconds, so it goes up as soon as
		// the advance lands - without ever taking the version the sim is about to
		// claim.
		if (
			holdPublishForSim({
				isAuthority: this.isAuthority(),
				roomBusy: this.isRoomBusy(),
			}) ||
			// (Even the device in charge: the step is someone else's.)
			this.stepClaimedElsewhere()
		) {
			const pendingCount = await this.pendingUploadCount();
			if (pendingCount > 0) {
				// Who holds it, and for how much longer if nobody clears it: an
				// overlong hold reads as a lease that ran out rather than a
				// clear. (Said once for a hold, not at every kick: the log keeps
				// only so many lines.)
				const { holderName: holder, busyUntil = 0 } = this.authority ?? {};
				const hold = `${holder} ${busyUntil} ${pendingCount}`;
				if (!this.heldForSim || this.saidHeld !== hold) {
					this.saidHeld = hold;
					syncDebugLog("v2:publish-held-for-sim", {
						pending: pendingCount,
						holder,
						busyForMs: Math.round(busyUntil - roomNow()),
					});
				}
				this.heldForSim = true;
			}
			await this.stepOvertaken();
			return false;
		}
		this.heldForSim = false;

		this.draining = true;
		try {
			const pending = await this.pendingIds();
			if (pending.length === 0) {
				if (this.busyUntilUploaded && this.advances === 0) {
					this.busyUntilUploaded = false;
					this.clearRoomBusy();
				}
				return true;
			}

			// Show the upload while it is happening. A sim is the one action where
			// the user genuinely needs to know not to close the app yet, and a
			// silent header during a slow push reads as "nothing is happening".
			let done = 0;
			this.onUploadingChange?.({ done, total: pending.length });
			while (done < pending.length) {
				const entry = await this.takeNext(pending[done]!);
				// (Dropped since, with the rest of its change; or found in the room.)
				if (entry) {
					const cut = await this.cutPending(entry);
					if (cut) {
						pending.splice(done, 1, ...cut);
						continue;
					}
					// Every device publishes the same way: as the next version. No
					// change ever waits on another device being online.
					const ok = await this.publishAsVersion(entry, pending[done + 1]);
					if (!ok) {
						return false;
					}
				}
				done += 1;
				this.onUploadingChange?.({ done, total: pending.length });
			}
			this.onUploadComplete?.();
			// An advance's queued upload just landed: the room can go.
			if (this.busyUntilUploaded && this.advances === 0) {
				this.busyUntilUploaded = false;
				this.clearRoomBusy();
			}
			return true;
		} catch (error) {
			// (As text: an Error is `{}` once the log entry is serialized.)
			syncDebugLog("v2:drain-failed", {
				error: String(error),
				stack:
					error instanceof Error
						? error.stack?.split("\n").slice(1, 4)
						: undefined,
			});
			return false;
		} finally {
			this.draining = false;
			this.nextUp = undefined;
			// Cleared on every exit - a drain that fails must not leave the header
			// claiming an upload is still in flight.
			this.onUploadingChange?.(undefined);
		}
	}

	// The ONE publish path, for every device: mint the next version. The
	// compare-and-set on the room's version pointer is the entire concurrency
	// story - whoever wins the CAS authored that version, the loser re-reads.
	// No change ever depends on another device being online.
	//
	// Staleness has two answers, on purpose (see actionLabels.ts):
	// - An ordinary edit whose base moved catches up and republishes on top of
	//   the new head - it is a whole-record statement of user intent, and it
	//   survives a race. Bounded retries; on exhaustion the entry stays
	//   durably queued for the next drain kick.
	// - A SIM, one game or a day of them, whose games (or whose day's end, or
	//   day of free agents) are in the room by then is taken back whole, loudly,
	//   as they land (moves.ts): a sim day derived from a world the room has
	//   moved past is exactly the artifact that forked v1 leagues when it was
	//   merged late. Over anything else it goes up like an edit.
	// - Any other TIMELINE ADVANCE whose base moved is DISCARDED, and the device
	//   snaps back to the chain via checkpoint recovery, in a room that has one.
	private async publishAsVersion(
		entry: Omit<ChangesetEntry, "seq">,
		// The entry after it in the queue.
		nextId?: string,
	): Promise<boolean> {
		if (
			!this.transport.publishAndCommitV2Version ||
			!this.transport.fetchRoomV2State
		) {
			return false;
		}
		const isAdvance = isTimelineAdvanceLabel(entry.action);

		// Queued under a ready-up step this device is holding (stepHold.ts).
		// One held for a hold that is over was never saved: dropped (the room
		// has it, if it got there, and the catch-up brings it back). One whose
		// step the room has turned down goes the same way.
		let hold: StepHold | undefined;
		if (entry.heldFor !== undefined) {
			hold = currentStepHold(this.code ?? "");
			if (hold?.id !== entry.heldFor || hold.doomed !== undefined) {
				syncDebugLog("v2:held-entry-dropped", {
					action: entry.action,
					doomed: hold?.id === entry.heldFor ? hold.doomed : undefined,
				});
				await this.removePending(entry.id);
				await this.takeNotifications(entry.id);
				if (hold?.id === entry.heldFor) {
					void this.settleStepHold();
				}
				return true;
			}
		}

		if (this.beforePublish) {
			let verdict: "publish" | "wait" = "publish";
			try {
				verdict = await this.beforePublish(entry);
			} catch (error) {
				syncDebugLog("v2:before-publish-failed", {
					action: entry.action,
					error: String(error),
				});
				verdict = "wait";
			}
			if (verdict === "wait") {
				return false;
			}
		}

		// Versions this entry's earlier parts already went up as (see
		// payloadParts.ts). Once one has, the rest is never thrown away as a
		// stale advance: it goes on top of whatever got in between, as an edit
		// does - its first part is the room's already.
		let partsUp = entry.continues ? 1 : 0;
		// (An edit is laid over whatever wins, or taken back, so it goes on until
		// it is through: a room of GMs all moving at once takes a few.)
		const tries = isAdvance ? 3 : EDIT_TRIES;
		// Races lost, and whether versions were applied here meanwhile.
		let attempt = 0;
		let reread = this.roomState === undefined;
		let caughtUp = false;
		// (Every pass either publishes, loses a race or catches up. A room that
		// never stands still long enough: later.)
		for (let pass = 0; attempt < tries && pass < 100; pass++) {
			// As it waits now: a version applied since it was read may have been
			// laid under it - or it was found in the room, or taken back
			// (moves.ts), and is off the queue.
			if (!(await this.refreshEntry(entry))) {
				return true;
			}
			// A team record this entry carries may be older than the one a
			// version just brought: merge human offers (offerBoardMerge.ts).
			if (caughtUp) {
				const merged = await mergeOfferBoards(entry.changeset, entry.action);
				if (merged > 0) {
					this.packed.delete(entry.id);
					syncDebugLog("v2:offer-boards-merged", {
						action: entry.action,
						teams: merged,
					});
				}
			}
			// Never author on top of state we don't have: catch up first,
			// publish second. The head is the local mirror (kept fresh by the
			// listener, the head probe, and our own commits) - NOT a fresh
			// server read, which can lag this device's own just-committed
			// version by a beat and made a burst of edits fight itself with
			// CAS conflicts on every entry. The mirror being stale-low is
			// harmless: the publishing transaction refuses a moved head and says
			// where it is, so the worst case is one retry. (A device that has
			// never seen the state doc at all asks.)
			if (reread) {
				reread = false;
				const state = await this.askHead(this.publishTimeoutMs);
				if (!state) {
					return false;
				}
				this.roomState = state;
				this.roomVersion = Math.max(this.roomVersion, state.version);
			}
			// (A held step's versions the room has taken are in memory, not in
			// the database's marker yet.)
			const applied = Math.max(
				await readAppliedVersion(),
				hold?.accepted ?? 0,
				this.takenUnsaved,
			);
			if (applied < this.roomVersion) {
				// A try whose answer was lost, landed after all.
				if (await this.sentEntryLanded(entry, applied)) {
					const { version } = entry.sent!;
					const inTurn = version === applied + 1;
					if (hold && inTurn) {
						hold.accepted = version;
						this.appliedMirror = Math.max(this.appliedMirror, version);
					}
					const left = await this.landedEntry(entry);
					if (hold && !inTurn) {
						// (The rest of the step after another version can't stand.)
						await this.doomStepHold(hold, "landed-out-of-turn");
						return true;
					}
					if (left) {
						partsUp += 1;
						attempt = 0;
						continue;
					}
					if (hold) {
						void this.settleStepHold();
					}
					return true;
				}
				// A held step the room has moved past: turned down, whatever
				// moved it - nothing is applied under a held step, so it can't
				// be laid on top (stepHold.ts).
				// (Even with a part of it up already: the room, which now has
				// that part and something else after it, is what every device
				// goes by.)
				if (hold) {
					await this.doomStepHold(hold, "room-moved");
					return false;
				}
				if (await this.stepOvertaken()) {
					return false;
				}
				if (
					isAdvance &&
					partsUp === 0 &&
					!(await this.rebaseStaleAdvance(entry, applied, this.roomVersion))
				) {
					return false;
				}
				const caught = await this.doCatchUpInline(this.roomState);
				if (!caught) {
					return false;
				}
				// Looked at again from the top: the versions just applied were laid
				// under it, or one of them was this very entry - and the room may
				// have moved on again already. (It used to go straight up from
				// here, as the version after wherever the room had got to by then:
				// with one in between that this device had never applied, it never
				// got it at all.)
				caughtUp = true;
				continue;
			}
			// The live listener applies versions too, and one may have landed
			// since the entry was read. From here to the numbering below nothing
			// waits, so this is the entry as it goes on top of `applied`.
			if (!this.isCurrent(entry)) {
				caughtUp = true;
				continue;
			}
			if (entry.takenBackAt !== undefined && entry.takenBackAt <= applied) {
				return true;
			}

			const target = Math.max(this.roomVersion, applied) + 1;
			const packStartedAt = Date.now();
			const part = await this.partOf(entry);
			const serialized = part.serialized;
			// ONE stamp for the payload and the pointer, from this device: how
			// this version is told to be this entry (sentEntryLanded). A try at
			// this very version whose answer never came may be there already, or
			// still get there first: this one goes with the same stamp, so that
			// whichever does is known. (1-1: a month of games, 20 s on its way
			// over a slow line, given up and there after all. With a stamp of its
			// own the next try lost to it as if to somebody else's, and the month
			// was taken back here with the rest of it still to go up.)
			const at = entry.sent?.version === target ? entry.sent.at : roomNow();
			const packMs = Date.now() - packStartedAt;
			await this.stampSent(entry, {
				version: target,
				at,
				...(part.rest.length > 0 ? { part: part.changes.length } : {}),
			});
			const commit = {
				version: target,
				authorId: this.transport.clientId,
				byName: this.localName,
				at,
				action: entry.action,
				// Small payloads ride the pointer doc itself, so receivers
				// apply them straight off the listener push with no reads.
				inlineDelta:
					serialized.length <= INLINE_DELTA_LIMIT ? serialized : undefined,
			};

			// Payload and pointer in ONE transaction, so publishing costs one
			// trip whatever its size - and while it is on its way, the next entry
			// is made ready to follow it.
			const sendStartedAt = Date.now();
			let head: V2StateDoc | undefined;
			const sending = withTimeout(
				this.transport.publishAndCommitV2Version(
					commit,
					serialized,
					target - 1,
					(lostTo) => {
						head = lostTo;
					},
				),
				this.publishTimeoutMs,
			);
			if (part.rest.length === 0) {
				this.prepareNext(nextId);
			}
			const won = await sending;
			this.headKnownAt = Date.now();
			// (For the log: how much of an upload is the making and how much the
			// sending of it.)
			const took = {
				kb: Math.round(serialized.length / 1000),
				records: part.changes.length,
				packMs,
				sendMs: Date.now() - sendStartedAt,
			};

			if (!won) {
				// Someone committed target concurrently - a genuine same-second
				// race, since the pre-action guard verified we started current.
				syncDebugLog("v2:cas-lost", {
					action: entry.action,
					target,
					attempt,
					head: head?.version,
				});
				const known = head !== undefined && head.version >= this.roomVersion;
				if (known) {
					this.roomState = head;
					this.roomVersion = head!.version;
				}
				attempt += 1;
				reread = !known;
				// It may have lost to a try of its own, which is known from the
				// top - asked for before anything is given up over it.
				if (!known && (hold || (isAdvance && partsUp === 0))) {
					const state = await this.askHead(this.publishTimeoutMs);
					if (state) {
						this.roomState = state;
						this.roomVersion = Math.max(this.roomVersion, state.version);
					}
				}
				if (await this.sentEntryLanded(entry, applied)) {
					continue;
				}
				if (hold) {
					await this.doomStepHold(hold, "lost-race");
					return false;
				}
				if (
					isAdvance &&
					partsUp === 0 &&
					!(await this.rebaseStaleAdvance(entry, applied, target))
				) {
					return false;
				}
				// Their version applies first, then this edit goes on top.
				continue;
			}

			// The local database ALREADY contains this mutation (it was made
			// here); the marker advances to match in its own transaction. A
			// crash before this lands is healed by the next catch-up
			// re-applying version `target` over identical records - idempotent
			// by construction.
			// A held step's version is in memory only: the room has it, and the
			// marker moves to it once it is saved (settleStepHold).
			// And the database must hold it BEFORE its marker says so: the save
			// used to come after the upload (afterAction), and an app closed in
			// between started again with the marker past a version it never
			// had, so it never got it (12-21: a day of free agency missing on
			// the very computer that ran it). Saved first; a save that fails
			// leaves the marker behind, and the next catch-up applies the same
			// version over it again.
			if (hold) {
				hold.accepted = Math.max(hold.accepted ?? 0, target);
			} else {
				// (And nothing is saved while a step's writes are held, or this
				// device is in the middle of something else: savesWait in
				// db/Cache.ts. saveTaken, then, or a catch-up.)
				let saved = false;
				try {
					saved = await idb.cache.flush();
				} catch (error) {
					syncDebugLog("v2:save-before-marker-failed", {
						version: target,
						error: String(error),
					});
				}
				if (saved) {
					await this.writeMarker(target);
				} else {
					this.takenUnsaved = target;
				}
			}
			this.noteVersion({
				version: target,
				authorId: this.transport.clientId,
				action: entry.action,
				at,
				records: part.changes.length,
				attrs: part.changes
					.filter((c) => c.store === "gameAttributes")
					.map((c) => String(c.id)),
			});
			this.appliedMirror = Math.max(this.appliedMirror, target);
			this.roomVersion = Math.max(this.roomVersion, target);

			if (part.rest.length > 0) {
				// What is left waits in the queue in this entry's place, so a
				// drain cut off here picks up after the part that went up.
				partsUp += 1;
				await this.shortenPending(entry, part.rest);
				syncDebugLog("v2:published", {
					version: target,
					action: entry.action,
					part: partsUp,
					left: part.rest.length,
					...took,
				});
				// The next part, with fresh tries.
				attempt = 0;
				continue;
			}

			await this.removePending(entry.id);
			const notifications = await this.takeNotifications(entry.id);
			for (const notification of notifications ?? []) {
				void this.publishNotification(notification).catch(() => {});
			}
			syncDebugLog("v2:published", {
				version: target,
				action: entry.action,
				...took,
			});
			if (hold) {
				void this.settleStepHold();
			}
			return true;
		}

		// Retries exhausted (a CAS storm - takes 3 concurrent commits inside a
		// few seconds). The entry stays durably queued; the health tick keeps
		// draining, and the next pass starts from a fresh read of the head.
		syncDebugLog("v2:publish-retries-exhausted", { action: entry.action });
		return false;
	}

	// A timeline advance that lost the race: keep it, or throw it away?
	//
	// Throwing it away is only half a move. The other half is snapping this
	// device's database back to a room checkpoint, which is what removes the
	// records the chain will never carry - and if that half cannot happen, a
	// discard leaves the device holding a day nobody else has, quietly. That is
	// exactly how a simmed day went missing (see publishGuards.ts). And when the
	// version that beat us touched nothing a played day reads or writes - a
	// trading card, which is what beat us that night - the advance was never
	// invalidated in the first place and simply belongs on top.
	//
	// Returns true to REBASE (the caller catches up and republishes), false when
	// the advance was discarded and the caller should give up on it.
	private async rebaseStaleAdvance(
		entry: Omit<ChangesetEntry, "seq">,
		applied: number,
		roomVersion: number,
	): Promise<boolean> {
		// A sim that can be taken back is, as the version it can't stand on lands
		// (moves.ts). Over any other, it goes up like an edit.
		if (entry.undo !== undefined) {
			return true;
		}
		// A fresh read, because the loser of a CAS is by definition looking at a
		// stale head - and this decides whether a whole day of games survives, so
		// one round trip is cheap.
		let state = this.roomState;
		const fetchState = this.transport.fetchRoomV2State?.bind(this.transport);
		try {
			if (fetchState) {
				state =
					(await withTimeout(fetchState(), this.publishTimeoutMs)) ?? state;
			}
		} catch {
			// Fall back to the mirror; the plan below is conservative without it.
		}
		if (state) {
			this.roomState = state;
			this.roomVersion = Math.max(this.roomVersion, state.version);
		}

		const head = Math.max(roomVersion, state?.version ?? 0);
		const plan = resolveStaleAdvancePlan({
			applied,
			roomVersion: head,
			hasCheckpoint: state?.checkpointVersion !== undefined,
			interveningStores: await this.interveningStores(applied, state),
		});
		syncDebugLog("v2:stale-advance-plan", {
			action: entry.action,
			applied,
			roomVersion: head,
			plan: plan.plan,
			reason: plan.reason,
		});
		if (plan.plan === "rebase") {
			return true;
		}
		await this.discardStaleAdvance(entry, applied, head);
		return false;
	}

	// Which stores the versions this device has not applied touched, when that
	// can be known for certain. Only the head version's payload is available
	// without another read, and only when it was small enough to ride the
	// pointer document - so this answers for a room exactly one version ahead
	// and returns undefined otherwise. Undefined means "assume it conflicts".
	private async interveningStores(
		applied: number,
		state: V2StateDoc | undefined,
	): Promise<string[] | undefined> {
		if (
			state === undefined ||
			state.inlineDelta === undefined ||
			state.version !== applied + 1
		) {
			return undefined;
		}
		try {
			const payload = deserializeChangeset(
				await decompressSerialized(state.inlineDelta),
			);
			const stores = payload.changes.map((change: { store: unknown }) =>
				String(change.store),
			);
			return [...new Set<string>(stores)];
		} catch {
			return undefined;
		}
	}

	// A timeline advance authored on a world the room has moved past, with a
	// checkpoint to fall back on: remove it from the queue, drop its
	// notifications, tell the user plainly, and snap this device back to the
	// chain's truth. The local database contains records the chain will never
	// carry, so the recovery is a forced checkpoint restore - the same "reject
	// the local change" rule that keeps every device an exact copy of the cloud.
	private async discardStaleAdvance(
		entry: Omit<ChangesetEntry, "seq">,
		applied: number,
		roomVersion: number,
	): Promise<boolean> {
		syncDebugLog("v2:stale-advance-discarded", {
			action: entry.action,
			applied,
			roomVersion,
		});
		console.error(
			`[sync] Discarded "${entry.action}": the league advanced on another device before this device's advance reached the cloud. Restoring this device to the room's state.`,
		);
		try {
			logEvent({
				type: "error",
				text: "Your last advance didn't reach the cloud before the league moved on from another device, so it was undone here. This device is re-syncing to the room's state.",
				saveToDb: false,
				persistent: true,
			});
		} catch {
			// UI notice only.
		}
		await this.dropChange(entry);
		this.mustRecoverFromCheckpoint = true;
		void this.catchUp();
		return false;
	}

	private restoreCheckpoint(payload: unknown, version: number): Promise<void> {
		return landBetweenEdits(async () => {
			await applyCheckpointV2(payload, version);
			this.appliedMirror = version;
			this.checkpointRestores += 1;
			await this.reapplyPendingAfterRestore();
		});
	}

	// A checkpoint restore just replaced the database with the room's truth,
	// which by definition lacks everything still waiting in this device's
	// outbox. Put it back, so the device shows what it is about to publish -
	// see reapplyOwnChangesLocally for the game that went missing on the very
	// device that simmed it.
	private async reapplyPendingAfterRestore(): Promise<void> {
		let pending: Omit<ChangesetEntry, "seq">[] = [];
		try {
			pending = await this.pendingEntries();
		} catch {
			return;
		}
		if (pending.length === 0) {
			return;
		}
		for (const entry of pending) {
			// Its patches were made from the copy before the restore: whole.
			let unpatched = false;
			for (const change of entry.changeset.changes) {
				if (change.type === "put" && change.patch !== undefined) {
					delete change.patch;
					unpatched = true;
				}
			}
			if (unpatched) {
				try {
					await this.updatePending(entry);
				} catch {
					// Kept in memory as whole either way for this publish.
				}
			}
			try {
				await layWaiting(entry);
			} catch (error) {
				syncDebugLog("v2:reapply-after-restore-failed", {
					action: entry.action,
					error: String(error),
				});
			}
		}
		syncDebugLog("v2:reapplied-pending-after-restore", {
			entries: pending.length,
		});
	}

	// Not a single-flight re-entry (doDrain holds the drain lock; catchUp's
	// chain would deadlock against callers awaiting the drain).
	private async doCatchUpInline(hintState?: V2StateDoc): Promise<boolean> {
		const wasCatchingUp = this.catchingUp;
		try {
			return await this.doCatchUp(hintState);
		} finally {
			this.catchingUp = wasCatchingUp;
		}
	}

	// ---- Checkpoints ---------------------------------------------------------

	// Called from the health tick, authority only. Publishes when the chain has
	// outgrown the last checkpoint (or has none), through the same integrity
	// gates as v1 - a damaged league cannot become the room's recovery point.
	//
	// SINGLE-FLIGHT, and this is not optional: a checkpoint build+upload takes
	// longer than one health tick, and two overlapping publishes of the same
	// version used to interleave their chunk writes into the same documents -
	// producing a checkpoint that no device could ever read (the field failure
	// that stranded a fresh joiner at version 0 retrying forever).
	async maybePublishCheckpoint({
		// Tests drive the cadence logic directly; production never passes this.
		enabled = AUTO_PUBLISH_CHECKPOINTS,
	}: { enabled?: boolean } = {}): Promise<void> {
		// See AUTO_PUBLISH_CHECKPOINTS: v2 uses the same whole-league builder, so
		// it has exactly the same way of killing a phone that holds authority.
		if (!enabled) {
			return;
		}
		if (
			this.stopped ||
			this.publishingCheckpoint ||
			!this.isAuthority() ||
			!this.transport.publishV2Checkpoint ||
			!this.transport.commitV2Checkpoint ||
			this.catchingUp ||
			this.draining ||
			sim.isActive() ||
			lock.get("newPhase") ||
			local.autoPlayUntil
		) {
			return;
		}
		// The one wall that matters most here: NEVER publish the loaded league
		// into a room it doesn't belong to. This path reads the whole current
		// database; without the guard, a league switch mid-session (or an
		// engine that outlived one) would checkpoint league A's data into
		// league B's room - full cross-league contamination in one write.
		if (!checkApplyGuard()) {
			return;
		}
		// Cheap to ask, ruinous to do - and nothing about a checkpoint is
		// urgent. Rate-limit the whole consideration, like v1 does, so an
		// active session can never be interrupted by the rebuild the moment
		// the version interval elapses.
		const now = Date.now();
		if (now - this.lastCheckpointCheckAt < CHECKPOINT_CHECK_MIN_MS) {
			return;
		}
		this.lastCheckpointCheckAt = now;
		this.publishingCheckpoint = true;
		try {
			// The head comes from the engine's mirror: the same health tick that
			// calls this just ran probeHead (a server read of this exact doc), so
			// a second fetch bought nothing. A stale mirror can only DELAY a
			// checkpoint by a tick; commitV2Checkpoint stamps `applied`, which is
			// this device's own database truth, so it can never mislabel one.
			const state = this.roomState;
			if (!state) {
				return;
			}
			const applied = await readAppliedVersion();
			if (applied < state.version) {
				return;
			}

			const last = state.checkpointVersion ?? 0;
			let mustReplace = false;
			if (
				state.checkpointVersion !== undefined &&
				state.checkpointChunkCount !== undefined &&
				!this.checkpointVettedForSession &&
				this.transport.fetchV2Checkpoint
			) {
				// Once per session, prove the room's recovery point is actually
				// usable: fetch it and parse it like a joiner would. An unreadable
				// checkpoint strands every future joiner, and only a caught-up
				// device can replace it - so the moment one notices, it must.
				this.checkpointVettedForSession = true;
				// Also a whole-league parse, so it is also timed - once per
				// session rather than per interval, but on a phone it is the same
				// order of cost as the publish it guards.
				const vetStartedAt = Date.now();
				try {
					const serialized = await this.transport.fetchV2Checkpoint(
						state.checkpointVersion,
						state.checkpointChunkCount,
						state.checkpointGeneration,
					);
					if (serialized === undefined) {
						mustReplace = true;
					} else {
						const payload = deserializeChangeset(
							await decompressSerialized(serialized),
						);
						if (validateRoomSnapshotPayload(payload).length > 0) {
							mustReplace = true;
						} else {
							// Only a DIFFERENT identity means another league's state is
							// sitting in this room, which every restorer refuses and which
							// therefore strands fresh joiners. A checkpoint with no
							// identity just predates the protection; restorers accept it,
							// so rebuilding the whole league over it would be an expensive
							// no-op.
							const localLeagueId = await readLocalLeagueId();
							const checkpointLeagueId = payloadLeagueId(
								(payload as any)?.stores,
							);
							if (
								localLeagueId !== undefined &&
								checkpointLeagueId !== undefined &&
								checkpointLeagueId !== localLeagueId
							) {
								mustReplace = true;
							}
						}
					}
				} catch {
					mustReplace = true;
				}
				syncDebugLog("v2:checkpoint-vetted", {
					version: state.checkpointVersion,
					ms: Date.now() - vetStartedAt,
					mustReplace,
				});
				if (mustReplace) {
					syncDebugLog("v2:checkpoint-unreadable-replacing", {
						version: state.checkpointVersion,
					});
				}
			}

			if (
				!mustReplace &&
				state.checkpointVersion !== undefined &&
				state.version - last < CHECKPOINT_EVERY_VERSIONS
			) {
				return;
			}

			const { problems } = await repairLeagueHistory("v2-pre-checkpoint");
			if (problems.length > 0) {
				syncDebugLog("v2:checkpoint-blocked-history", { problems });
				return;
			}
			const integrityProblems = await checkLeagueIntegrity();
			if (integrityProblems.length > 0) {
				syncDebugLog("v2:checkpoint-blocked-integrity", {
					problems: integrityProblems,
				});
				return;
			}

			// The expensive part: the entire league into memory, stringified and
			// gzipped. Timed and sized so the capture shows what this actually
			// costs on the device that runs it - the number that would have made
			// the 25-version cadence obviously wrong.
			//
			// And on a device where it does not fit, it is not slow, it is fatal:
			// iOS kills the worker mid-build, the app reloads, the authority finds
			// the room still has no checkpoint, and builds again. Crashing with
			// nobody touching the phone. The cadence constants above cannot help,
			// because a crash resets them - only a note that survives the process
			// can. One attempt; a device that cannot do this stops volunteering and
			// the room waits for one that can.
			const publishOp = "checkpoint-publish";
			const publishLid = g.get("lid");
			if (!(await claimRecoveryAttempt(publishLid, publishOp))) {
				console.error(
					"[sync] Not building a room checkpoint on this device: the last attempt didn't finish (it likely ran out of memory). Another device in the room will publish one.",
				);
				return;
			}
			let payload;
			let serialized;
			const buildStartedAt = Date.now();
			try {
				payload = await buildRoomSnapshotPayload();
				serialized = await compressSerialized(serializeChangeset(payload));
			} finally {
				await clearRecoveryAttempt(publishLid, publishOp);
			}
			const buildMs = Date.now() - buildStartedAt;
			// A fresh generation per publish: chunks land at generation-unique doc
			// ids and the pointer flips to them only at commit, so a reader can
			// NEVER see half of one publish spliced with half of another.
			const generation = makeId().slice(0, 8);
			const chunkCount = await this.transport.publishV2Checkpoint(
				applied,
				serialized,
				generation,
			);
			await this.transport.commitV2Checkpoint(applied, chunkCount, generation);
			syncDebugLog("v2:checkpoint-published", {
				version: applied,
				chunkCount,
				generation,
				bytes: serialized.length,
				buildMs,
			});

			if (last > 0 && !mustReplace) {
				try {
					await this.transport.deleteV2DeltasBefore?.(last);
				} catch {
					// Housekeeping.
				}
			}
		} catch (error) {
			syncDebugLog("v2:checkpoint-failed", { error: String(error) });
		} finally {
			this.publishingCheckpoint = false;
		}
	}

	// ---- Internals -----------------------------------------------------------

	// What the room took of ours while nothing could be saved, saved now, and the
	// marker with it. (After every action, and on the health tick for what the
	// room took after the last one.)
	async saveTaken() {
		const version = this.takenUnsaved;
		if (version === 0 || !(await idb.cache.flush())) {
			return;
		}
		// (Only ever forward: a catch-up may have moved it meanwhile.)
		const transaction = (idb.league as any).transaction(
			"gameAttributes",
			"readwrite",
		);
		const store = transaction.objectStore("gameAttributes");
		const row = await store.get("syncV2AppliedVersion");
		if (version > (row?.value ?? 0)) {
			store.put({ key: "syncV2AppliedVersion", value: version });
		}
		await transaction.done;
		if (this.takenUnsaved === version) {
			this.takenUnsaved = 0;
		}
	}

	// (`replayThrough`: a walk back over the room's versions starts here, in the
	// same transaction - see REPLAY_THROUGH_KEY.)
	private async writeMarker(version: number, replayThrough?: number) {
		const transaction = (idb.league as any).transaction(
			"gameAttributes",
			"readwrite",
		);
		transaction.objectStore("gameAttributes").put({
			key: "syncV2AppliedVersion",
			value: version,
		});
		if (replayThrough !== undefined) {
			transaction.objectStore("gameAttributes").put({
				key: REPLAY_THROUGH_KEY,
				value: replayThrough,
			});
		}
		await transaction.done;
		void g;
	}
}
