import { releaseHoldOnLeave } from "./v2/stepHold.ts";
import { holdRunLock } from "./runAlive.ts";
import { frozenRatingsOf } from "../../util/courtRatings.ts";
import {
	hasStoodDown,
	setStandDownHandler,
	stillSyncOwner,
	takeSyncOwnership,
} from "./instanceOwner.ts";
import { SyncEngineV2 } from "./v2/engine.ts";
import {
	formatInjuryForensics,
	getInjuryForensics,
} from "./injuryForensics.ts";
import {
	formatPhaseForensics,
	getPhaseForensics,
} from "../phase/phaseForensics.ts";
import type { FirebaseTransport } from "./FirebaseTransport.ts";
import { outbox } from "./outbox.ts";
import { loadSyncBackend } from "./loadSyncBackend.ts";
import { setActiveFirebaseConfig } from "./firebaseAppState.ts";
import type { FirebaseConfig } from "./firebaseConfig.ts";
import { SERVER_NAME, type OwnServer } from "../../../common/leagueServer.ts";
import { setApplyGuard } from "./applyGuard.ts";
import {
	nudgeDraftReady,
	reassertPhaseReady,
	setupDraftReady,
	teardownDraftReady,
} from "./draftReady.ts";
import {
	completeDeferredSimDayFence,
	renewSimDaySlices,
	giveBackSimDaySlices,
	revalidateQueuedSingleGame,
	setupSimDayFence,
	teardownSimDayFence,
} from "./simDayFence.ts";
import { setupOwnBoards, teardownOwnBoards } from "./ownBoards.ts";
import { setupFaBoard, teardownFaBoard } from "./faBoard.ts";
import { shownSchoolSid } from "../collegeLevel/shownSchool.ts";
import {
	beginLiveChat,
	persistLiveChatToReplay,
	setupLiveChat,
	teardownLiveChat,
} from "./liveChat.ts";
import { setupTriviaScores, teardownTriviaScores } from "./triviaScores.ts";
import {
	GLANCE_STORES,
	scheduleGlance,
	setupGlance,
	teardownGlance,
} from "./glance.ts";
import {
	noteLiveGames,
	refreshLiveWatchers,
	setupLiveWatchers,
	teardownLiveWatchers,
} from "./liveWatchers.ts";
import { landBetweenEdits } from "./editTurns.ts";
import { getSyncEngine, setSyncEngine } from "./engineHolder.ts";
import {
	clearRoomAutoPlay,
	getRoomAutoPlay,
	setRoomAutoPlay,
} from "./roomAutoPlayClock.ts";
import { createCloseFinishes } from "./closeFinish.ts";
import { setLiveHoldHook, type LiveHold } from "./liveBroadcastHook.ts";
import {
	setLiveResultNotice,
	setLiveWatchGate,
	setPhasePaintHold,
} from "./liveWatchGate.ts";
import {
	broadcastStillLiveAfterReconnect,
	chooseFocusGame,
	createFollowerHold,
	createLiveResultWait,
	createRoomLiveCheck,
	decideFollowAction,
	followGivenUp,
	liveGameHold,
	mateLiveCall,
	shouldServeFollowedPayload,
} from "./liveBroadcastFollow.ts";
import { createWakeClock, HEALTH_TICK_MS } from "./wakeClock.ts";
import {
	createLatestOnlyQueue,
	createLiveGameSweep,
} from "./liveGameLeftovers.ts";
import { isLiveSimNotificationHoldActive } from "./liveSimNotificationHold.ts";
import {
	clockGameLabel,
	clockGamesShown,
	clockStartedAt,
	createClockGamePlays,
	createClockTicker,
	type ClockGamePlays,
} from "./clockLive.ts";
import { createRoomClockCheck } from "./roomClock.ts";
import { createLiveRows } from "./liveRows.ts";
import { liveBox, liveFacts } from "../../../common/liveFacts.ts";
import { gamesGoingIn } from "../../util/gamesGoingIn.ts";
import { setLiveScreen } from "../sportsbook/liveScreen.ts";
import {
	readLocalLeagueId,
	resolveLeagueIdentity,
	writeLocalLeagueId,
} from "./leagueIdentity.ts";
import {
	buildUnsyncedDaysChangeset,
	describeUnsyncedDays,
	type UnsyncedDaysReport,
} from "./republishUnsyncedDays.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { runBecameSimmerHooks } from "./simmerHooks.ts";
import { idb } from "../../db/index.ts";
import {
	g,
	helpers,
	local,
	logEvent,
	toUI,
	updatePhase,
	updatePlayMenu,
} from "../../util/index.ts";
import {
	ignoreHostClosedError,
	liveFlagShown,
	tabOpen,
} from "../../util/toUI.ts";
import { coarseConnectionChanged } from "../../util/proCollege.ts";
import { getPhaseShown } from "../../util/liveGameGate.ts";
import {
	liveSpoilerGids,
	setLiveClockProvider,
	setLiveSpoilerProvider,
} from "../../util/liveSpoilers.ts";
import {
	liveClockGame,
	liveClockGames,
	liveClockGids,
	noteClockGame,
	setClockGamesListener,
	writingClockGames,
	type LiveClockGame,
} from "../../util/clockGames.ts";
import { releaseHeldNotifications } from "../../util/liveNotifications.ts";
import { initUILocalGames } from "../../util/initUILocalGames.ts";
import { env } from "../../util/env.ts";
import { ERROR_MESSAGE_SYNC_ROOM_MISMATCH } from "../../../common/constants.ts";
import { serializeChangeset, deserializeChangeset } from "./serialize.ts";
import {
	flushDeferredRefreshAfterLive,
	repairAggregatesFromGames,
} from "./changeset.ts";
import { stallTracker, withRescue } from "./connectRescue.ts";
import { beginDiscordPost } from "./discordRoom.ts";
import { syncDebugLog } from "./debugLog.ts";
import { repairLeagueHistory } from "./historyRepair.ts";
import { checkLeagueIntegrity } from "./leagueIntegrity.ts";
import { league } from "../index.ts";
import gameAttributesToUI from "../league/gameAttributesToUI.ts";
import { readRecoveryAttempt } from "./recoveryBreadcrumb.ts";
import { createLiveHoldLease } from "./liveHoldLease.ts";
import {
	createMissedGames,
	missedGamesSettled,
	missedGamesTick,
	setMissedGames,
} from "./missedGames.ts";
import {
	inChargeHere,
	isCommissioner,
	leagueServer,
	leagueServerChanged,
	setServerKeys,
	setupLeagueServer,
	simmedByServer,
	teardownLeagueServer,
	wakeIfWaiting,
	type ServerKeys,
} from "./leagueServer.ts";
import { endLotteryReveal } from "./notifications.ts";
import { lookForOffers } from "./offersNews.ts";
import { loadPartHere, onlyWatches, partHere } from "./partHere.ts";
import { pickAllStars } from "./pickAllStars.ts";
import { UNSENT_KEPT_MS } from "../../../common/syncRetention.ts";
import type { LiveBroadcastMeta } from "./types.ts";
import type {
	Conditions,
	LiveGameGoingIn,
	LiveBox,
	LiveScore,
	LiveSync3D,
	MpLiveGame,
	SyncedAutoPlay,
} from "../../../common/types.ts";
import { PHASE } from "../../../common/constants.ts";
import {
	clockGameCursor,
	clockGameLines,
	clockGameView,
	type ClockGame,
	type ClockGameLine,
} from "../../../common/clockGame.ts";
import {
	getRoomClockOffset,
	roomNow,
	setRoomClockOffset,
} from "../../../common/roomClock.ts";

// This device's catch-up watermark for a league, stored in the durable meta DB
// so it survives refreshes - so we only replay what we missed.
const loadWatermark = async (lid: number | undefined): Promise<number> => {
	if (typeof lid !== "number") {
		return 0;
	}
	const league = await idb.meta.get("leagues", lid);
	return league?.syncWatermark ?? 0;
};

const loadPersistedSyncSession = async (
	lid: number | undefined,
): Promise<{ code: string; isHost: boolean } | undefined> => {
	if (typeof lid !== "number") {
		return undefined;
	}
	const league = await idb.meta.get("leagues", lid);
	const code = league?.syncCode;
	if (typeof code === "string" && code.trim() !== "") {
		return { code: code.trim(), isHost: !!league?.syncIsHost };
	}
	return undefined;
};

const savePersistedSyncSession = async (
	lid: number | undefined,
	session: { code: string; isHost: boolean },
) => {
	if (typeof lid !== "number") {
		return;
	}
	const league = await idb.meta.get("leagues", lid);
	if (league) {
		league.syncCode = session.code.trim();
		league.syncIsHost = session.isHost;
		await idb.meta.put("leagues", league);
	}
};

const clearPersistedSyncSession = async (lid: number | undefined) => {
	if (typeof lid !== "number") {
		return;
	}
	const league = await idb.meta.get("leagues", lid);
	if (league) {
		if (league.syncServer) {
			league.syncServerBefore = league.syncCode;
		}
		delete league.syncCode;
		delete league.syncIsHost;
		delete league.syncClockOffset;
		delete league.syncServer;
		delete league.syncPart;
		await idb.meta.put("leagues", league);
	}
};

// This device's display name in shared rooms. Device-scoped rather than
// per-league, because the same person on the same browser is the same person in
// every room they join. Unset (or blank) means "fall back to the team I manage".
export const loadSyncDeviceName = async (): Promise<string | undefined> => {
	const stored = await idb.meta.get("attributes", "syncDeviceName");
	return typeof stored === "string" && stored.trim() !== ""
		? stored.trim()
		: undefined;
};

// What everyone ELSE sees next to this device's sims, notes, cards and
// notifications. The engine ships with the placeholder "You", and nothing ever
// replaced it - the one writer, registerMember, is only reached by enabling push
// notifications, and its single caller passes no name. So every shared string in
// the room read "You": "You is in charge of simming", notes authored by "You".
// Prefer an explicit name, then the team this device manages (already unique per
// person in a shared league, and needs no setup), then a neutral fallback.
export const resolveSyncLocalName = async (): Promise<string> => {
	const explicit = await loadSyncDeviceName();
	if (explicit !== undefined) {
		return explicit;
	}
	if (partHere() && !partHere()!.team) {
		return "Viewer";
	}
	try {
		const tid = g.get("userTid");
		const team = g.get("teamInfoCache")[tid];
		if (team) {
			return `${team.region} ${team.name}`;
		}
	} catch {
		// g isn't loaded (or this league has no team for the tid); the neutral
		// fallback below is still better than the placeholder.
	}
	return "Another device";
};

// A room that has been running since before devices had real names still holds
// an authority doc whose holderName is the old "You" placeholder, and that
// renders as "You is in charge of simming" on every OTHER device. Treat it as
// unnamed so the existing "Another device" fallbacks take over; it fixes itself
// for real the next time that device claims.
const displayHolderName = (holderName: string | undefined) =>
	holderName === "You" ? undefined : holderName;

// Recompute this device's display name and push it everywhere the room reads it.
// Cheap and idempotent: returns without a single write when nothing changed.
// Never throws - the local name is applied before any cloud write is attempted,
// and a failed write is retried by the next refresh. A rename must not be able
// to fail a connect.
export const refreshSyncLocalName = async () => {
	const engine = getSyncEngine();
	if (!engine) {
		return;
	}
	try {
		await engine.setLocalName(await resolveSyncLocalName());
	} catch {}
};

// The league file's room-binding fingerprint (see League.syncLeagueId).
const loadSyncLeagueId = async (
	lid: number | undefined,
): Promise<string | undefined> => {
	if (typeof lid !== "number") {
		return undefined;
	}
	const league = await idb.meta.get("leagues", lid);
	return typeof league?.syncLeagueId === "string"
		? league.syncLeagueId
		: undefined;
};

const saveSyncLeagueId = async (lid: number | undefined, leagueId: string) => {
	if (typeof lid !== "number") {
		return;
	}
	const league = await idb.meta.get("leagues", lid);
	if (league) {
		league.syncLeagueId = leagueId;
		await idb.meta.put("leagues", league);
	}
};

const makeLeagueId = (): string => {
	if (typeof crypto !== "undefined" && crypto.randomUUID) {
		return crypto.randomUUID();
	}
	return `${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
};

// Durable "this device silently skipped a bulk change" marker (see
// League.syncResyncNeeded). Set by the engine when it abandons a batch; read on
// connect to trigger a self-healing full-log resync. Survives reloads, unlike the
// engine's in-memory abandoned-batch set.
// How much of the log the recovery paths re-read: RESYNC_WINDOW_ENTRIES, from
// the engine, so every automatic replay is bounded the same way. Unbounded
// reads take minutes on a phone and have to COMPLETE to do any good, so they
// never did.

const loadResyncNeeded = async (lid: number | undefined): Promise<boolean> => {
	if (typeof lid !== "number") {
		return false;
	}
	const league = await idb.meta.get("leagues", lid);
	return !!league?.syncResyncNeeded;
};

const saveResyncNeeded = async (lid: number | undefined, value: boolean) => {
	if (typeof lid !== "number") {
		return;
	}
	const league = await idb.meta.get("leagues", lid);
	if (league) {
		if (value) {
			league.syncResyncNeeded = true;
		} else {
			delete league.syncResyncNeeded;
			// Healed, so the clock behind the user-facing warning starts over.
			delete league.syncMissingDataSince;
		}
		await idb.meta.put("leagues", league);
	}
};
let watermarkTrailingTimer: ReturnType<typeof setTimeout> | undefined;

// The room's time (roomClock.ts): what it was found to be goes to the pages,
// and is kept with the league.
const roomClockCheck = createRoomClockCheck({
	ask: async () => currentTransport?.serverTime?.(),
	onChange: (offset) => {
		setRoomClockOffset(offset);
		void toUI("updateLocal", [{ mpClockOffset: offset }]);
		clockTicker.changed();
		void (async () => {
			// (Over by the time this device had till now, and not by the room's.)
			for (const game of await idb.cache.games.getAll()) {
				noteClockGame(game);
			}
		})().catch(() => {});
		void (async () => {
			const lid = connectedLid;
			const league =
				lid === undefined ? undefined : await idb.meta.get("leagues", lid);
			if (league) {
				league.syncClockOffset = offset;
				await idb.meta.put("leagues", league);
			}
		})().catch(() => {});
	},
});

// The room we're currently connected to (if any), so the UI can reflect
// connection state - including after an auto-reconnect it didn't drive.
let currentCode: string | undefined;

// Which league (lid) the current sync session belongs to. A sync room is tied to
// ONE league file, so switching to a DIFFERENT league must drop the session. This
// lets us disconnect precisely (connected-for-a-different-lid) instead of guessing
// from "was a league previously open", which missed the case of loading a new
// league straight from the New League page (where the previous lid was already
// cleared, so the old connection leaked into the new file's sync page).
let connectedLid: number | undefined;

// The lid the live sync session belongs to (undefined when not connected).
export const getConnectedLid = (): number | undefined => connectedLid;
// Name of whoever currently is in charge of simming (for display), from the shared doc.
let currentHostName: string | undefined;
// (A league's server is in charge from before it is up.)
const hostName = () =>
	currentHostName ?? (simmedByServer() ? SERVER_NAME : undefined);
let currentCloudReady = false;

// Whether this device is *supposed* to be in a sync session. Stays true across
// the async reconnect after a refresh, and even if that reconnect fails - so we
// can gate simming until the connection is actually live, instead of letting
// the device sim while offline and silently diverge from the league.
let syncRequired = false;

// A low-frequency timer that force-fetches anything after our watermark, so a
// device doesn't sit waiting on Firestore's real-time push (which stalls on a
// throttled phone - a big change could otherwise take many minutes to arrive).
// Worker timers are themselves throttled when the tab is backgrounded, so this
// effectively runs while the app is in the foreground, which is exactly when we
// want it. Undefined when not connected.
let catchUpTimer: ReturnType<typeof setInterval> | undefined;
// The live changes listener delivers new deltas in real time for free; this
// poll is only a BACKSTOP for a silently-dropped listener. So it runs
// infrequently, and each tick skips its (billed) catch-up read when the listener
// has proven itself alive by delivering within this window - which eliminates
// the steady-state read cost in an active room. A quiet/idle room has no
// deliveries, so it still probes once per interval to detect a dead listener.
const CATCH_UP_INTERVAL_MS = 30000;

// How many recent log entries the activity panel reads. Bounded so it renders a
// list instead of pulling a whole season's worth of change docs.
const SYNC_ACTIVITY_LIMIT = 200;

// The header status dot goes red if we haven't confirmed live cloud contact in
// this long. Must exceed the catch-up interval so a HEALTHY but idle connection
// (which the backstop poll refreshes once per CATCH_UP_INTERVAL_MS) stays green;
// a genuinely dead one goes red after this.
const HEALTH_STALE_MS = 45000;
const WATCHERS_PROBE_TICKS = 6;
let ticks = 0;
let healthTimer: ReturnType<typeof setInterval> | undefined;
let lastHealthPushed: boolean | undefined;

// Monotonic count of confirmed uploads; the UI flashes a "synced ✓" when it ticks.
let uploadOkCounter = 0;

// The tid last written to this device's member doc. Targeted notifications are
// delivered by matching the member doc's tid, which was previously stamped only
// when push was first enabled - so switching teams silently un-targeted the
// device (its sim results / playoff pings went to the old team). The health
// tick re-stamps it whenever it drifts.
let lastMemberTid: number | undefined;
// And its school on the college level (null: none), so its school's games
// reach it the same way. Undefined until written.
let lastMemberSid: number | null | undefined;

// How many local deltas are queued (durably) but not yet confirmed in the
// cloud. Mirrored to the UI so unuploaded changes are always visible instead of
// silently waiting.
let lastPendingUploads = 0;
const pushPendingUploads = (count: number) => {
	if (count !== lastPendingUploads) {
		lastPendingUploads = count;
		void toUI("updateLocal", [{ mpPendingUploads: count }]);
	}
};

const pushHealth = () => {
	const age = getSyncEngine()?.contactAge();
	const healthy = age !== undefined && age < HEALTH_STALE_MS;
	if (healthy !== lastHealthPushed) {
		lastHealthPushed = healthy;
		void toUI("updateLocal", [{ mpSyncHealthy: healthy }]);
	}
};

// Whether conflict-prone edits are blocked right now (the sim authority is
// mid-sim, or this device hasn't caught up). Pushed to the UI so the header can
// show a "simming…" indicator - so a blocked trade/roster move reads as expected
// rather than a glitch. Only meaningful on a follower; the sim authority is never
// blocked. Pushed on change from the authority subscription, the watermark
// advance, and the health tick (which also catches a lease that quietly expired).
// (Never where a league has a server of its own: a move goes to it, and it takes
// them between two days of a sim.)
let lastEditsPausedPushed: boolean | undefined;
const areEditsPaused = () => {
	const engine = getSyncEngine();
	return (
		engine !== undefined &&
		!engine.isAuthority() &&
		!simmedByServer() &&
		(engine.isRoomBusy() || !engine.isCaughtUp())
	);
};
const pushEditsPaused = () => {
	const paused = areEditsPaused();
	if (paused !== lastEditsPausedPushed) {
		lastEditsPausedPushed = paused;
		void toUI("updateLocal", [{ mpEditsPaused: paused }]);
	}
};

// Unconditionally re-assert the FULL multiplayer-sync UI state from the engine's
// actual state. The individual mpSync* fields are driven by several independent
// updateLocal pushes, and the UI's own resetLeague() zeroes them; either can
// leave the UI out of sync with a still-connected engine - e.g. showing "nobody
// simming" with the Play menu unlocked while the worker is really connected and
// following (the sim is correctly gated server-side, but the UI looks wrong
// until a manual refresh). This reads the engine directly (not the clobberable
// UI mirrors), so calling it heals any such drift. Called on every health tick
// and whenever the UI asks to re-sync, so the fix is automatic. Deliberately NOT
// deduped: the whole point is to overwrite a UI that has silently drifted, which
// the worker can't detect. Redundant identical pushes don't re-render the UI
// (selectors compare shallowly).
const pushSyncStateFull = () => {
	const engine = getSyncEngine();
	const authority = engine?.getAuthority();
	const age = engine?.contactAge();
	const healthy = age !== undefined && age < HEALTH_STALE_MS;
	const editsPaused = areEditsPaused();

	// Keep the dedup sentinels consistent so the event-driven pushers agree.
	lastHealthPushed = healthy;
	lastEditsPausedPushed = editsPaused;
	currentHostName = displayHolderName(authority?.holderName);

	void toUI("updateLocal", [
		{
			mpSyncActive: engine !== undefined,
			mpSyncReconnecting: isReconnecting(),
			mpSyncIsHost: inChargeHere(),
			mpSyncServer: simmedByServer(),
			mpCommissioner: isCommissioner(),
			mpPart: partHere(),
			mpOnlyWatches: onlyWatches(),
			mpSyncHostName: hostName(),
			mpSyncReady: engine !== undefined && currentCloudReady,
			mpSyncHealthy: healthy,
			mpEditsPaused: editsPaused,
			mpPendingUploads: lastPendingUploads,
			// The room's auto play comes from a subscription that fires only when
			// it changes, so a tab opened after the last change (a reload while
			// another tab, or the browser, kept this worker alive) never heard it
			// and showed "Auto play is off" with no countdown. Re-sent with the
			// rest; the UI ignores a copy equal to what it already has.
			mpAutoPlay: getRoomAutoPlay(),
			mpClockOffset: getRoomClockOffset(),
		},
	]);
	reassertPhaseReady();
};

// Re-push the current sync state to the UI on demand. The UI calls this when it
// may have drifted from the engine - notably when an auto-reconnect finds the
// worker's engine ALREADY connected (so it does no connect that would push
// state) but the UI local state was reset (e.g. the tab reloaded while a
// persistent worker kept the engine alive).
// `keys`: what it may ask of the league's own server, as it is now.
export const refreshSyncUIState = (keys?: ServerKeys) => {
	if (keys) {
		setServerKeys(keys);
		void leagueServerChanged();
	}
	pushSyncStateFull();
	// Live games are pushed on change too (deduped), so a fresh tab gets them now.
	lastLiveGamesPushed = "";
	lastGoingInPushed = undefined;
	pushLiveGames();
	refreshLiveWatchers();
	if (followedBroadcast?.clock) {
		followedBroadcast.clock.cursor = undefined;
		clockTicker.changed();
	}
};

// A foreground kick from the UI: the user just brought the app back (tab
// visible, window focused, PWA resumed), which is precisely when a
// backgrounded browser's parked connection has left the screen stale. Sync
// NOW - probe the head, drain anything queued, re-assert the UI state -
// instead of waiting out the next timer tick.
export const syncNudge = () => {
	wakeClock.woke();
	// (What has happened on the league's clock meanwhile, before anything else.)
	clockTicker.changed();
	void roomClockCheck.woke();
	const engine = getSyncEngine();
	if (!engine) {
		return;
	}
	void engine.probeHead(true);
	void engine.drainOutbox();
	nudgeDraftReady();
	pushSyncStateFull();
};

// The live transport + auto-play subscription for the current room, so the
// simmer can publish its schedule and every device can watch it.
let currentTransport: FirebaseTransport | undefined;
let autoPlayUnsub: (() => void) | undefined;
// The room's auto play as the subscription last gave it (re-sent to the UI
// with the rest of the sync state, pushSyncStateFull) is kept in
// roomAutoPlayClock.ts.

// ---------------------------------------------------------------------------
// Live-sim broadcast (Mode B: lockstep). When the sim authority live-sims a game,
// it publishes the immutable play-by-play once and heartbeats a moving cursor;
// every follower navigates to the live game and replays to that cursor, so all
// devices see exactly what the simmer sees, live. See types.ts LiveBroadcastMeta.
// ---------------------------------------------------------------------------

// How long a broadcast stays "live" without a heartbeat before followers treat
// it as ended (crash recovery). Generously above the ~400ms UI heartbeat.
const LIVE_BROADCAST_LEASE_MS = 12_000;

// Time this device spent parked in the background is not time the
// broadcaster was silent - see QUIET_WATCH_MS.
const wakeClock = createWakeClock(HEALTH_TICK_MS, roomNow);

// The subscription every device keeps on the broadcast meta doc.
let liveBroadcastUnsub: (() => void) | undefined;

// Set on the BROADCASTER while it's broadcasting (for heartbeats + teardown).
// Kept across a reconnect to the same room, so a dropped connection mid game
// picks the broadcast back up rather than leaving its doc behind (see
// resumeLiveBroadcast).
let activeBroadcast:
	| {
			gid: number;
			startedAt: number;
			chunkCount: number;
			byName: string;
			label: string;
			tids: [number, number] | undefined;
			day: number | undefined;
			playoffs: boolean;
			// Its page's last heartbeat (see liveGameHoldingDay).
			beatAt: number;
			// The lease on the last heartbeat the server took: what the room has
			// heard of this game (see broadcastStillLiveAfterReconnect).
			liveUntil: number;
			// The room and league it is in: a reconnect to these picks it back up,
			// however many tries that takes.
			code: string | undefined;
			lid: number | undefined;
	  }
	| undefined;

// The game a live broadcast is being started for, from before its payload is
// written: its docs are this device's, mid write (see sweepLiveGames).
let startingLiveGid: number | undefined;

// Set on a FOLLOWER while it's watching someone else's broadcast. Tracks which
// broadcast (startedAt) we've already navigated to, and the lease expiry so a
// crashed broadcaster unlocks us.
// `over` flips when THIS device's playback reached the game's final play: the
// show is finished on this screen even though the broadcaster may still be
// parked on their live game page (their exit is what ends the broadcast doc).
// Only the spoiler gate reads it - the follow itself stays, so the
// broadcaster's continuing heartbeats don't re-navigate or re-freeze us.
//
// `left` flips when this device walked out of the playback (the Leave button,
// or any other way off the live game page). The record STAYS - it is what stops
// the very next cursor heartbeat from marching them straight back in - and the
// header pill takes over as the way back.
let followedBroadcast:
	| {
			startedAt: number;
			gid: number;
			expiresAt: number;
			// When this device last heard it live, by its own clock.
			heardAt: number;
			over?: boolean;
			left?: boolean;
			// The broadcast is gone - the simmer left their game - while this
			// screen was still part way through it (see handleLiveBroadcastMeta),
			// and when that was.
			ended?: boolean;
			endedAt?: number;
			// The page still playing it on by itself, last heard (see
			// noteLiveWatchAlive).
			aliveAt?: number;
			// Asked whether to watch it, not answered yet (see offerBroadcast).
			offered?: boolean;
			// Not a league mate's: one live by the league's clock, which plays it
			// out here on its own (watchClockGame). The league it's of, and where
			// its lines fall.
			clock?: {
				lid: unknown;
				game: LiveClockGame;
				lines: ClockGameLine[];
				cursor?: number;
			};
	  }
	| undefined;
// Gone quiet for good here: no heartbeat heard for long enough while this
// device was awake to hear one (see followGivenUp).
const followIsOver = (f: NonNullable<typeof followedBroadcast>) =>
	f.clock === undefined &&
	followGivenUp({
		now: roomNow(),
		expiresAt: f.expiresAt,
		heardAt: f.heardAt,
		wokeAt: wakeClock.wokeAt(),
		watching: !f.offered && !f.over && !f.left && !f.ended,
		leaseMs: LIVE_BROADCAST_LEASE_MS,
	});
// A watch that outlived its broadcast still ends some time, even if the page
// never says so (a tab that died): this gives up on it.
const ENDED_WATCH_CAP_MS = 30 * 60 * 1000;
let endedWatchTimer: ReturnType<typeof setTimeout> | undefined;
const armEndedWatchCap = (watching: NonNullable<typeof followedBroadcast>) => {
	clearTimeout(endedWatchTimer);
	endedWatchTimer = setTimeout(() => {
		if (followedBroadcast === watching && !watching.over) {
			if (watching.offered) {
				followedBroadcastPayload = undefined;
				withdrawOffer();
			}
			watching.over = true;
			settleAwaitedLiveResult(watching.gid);
			releaseFollowerHold("watch-outlived-broadcast");
		}
	}, ENDED_WATCH_CAP_MS);
};

// A live sim of this device's OWN game is underway: requested, being simmed,
// or playing back. The gid is only known once the game is written, so the
// seconds before that - the fence claim, the sim itself - are covered by the
// notification hold, which play.ts arms at the click and onLiveSimOver
// releases with everything else. What this answers: never pull this device
// into somebody else's broadcast, and never let a follow ending release the
// spoiler hold that this sim owns.
//
// Requests to watch a game of this device's own live count from the click on:
// the guard in front of the sim makes round trips to the cloud that can take
// seconds, and a broadcast landing in that window used to pull the device into
// somebody else's game just as its own was about to arrive (see
// beginOwnLiveSimRequest).
let ownLiveSimRequests = 0;
const ownLiveSimUnderway = () =>
	ownLiveSimRequests > 0 ||
	local.liveSimGid !== undefined ||
	isLiveSimNotificationHoldActive();

// Whether WE (as a follower) hold the header freeze (liveGameInProgress) for a
// broadcast. Tracked separately from followedBroadcast so that if we bail out
// of a follow attempt (payload not ready, error) - which clears
// followedBroadcast - the freeze is still guaranteed to get released. Otherwise
// the "Live game in progress" banner sticks on forever. See createFollowerHold
// for the other owner of that flag, and why a follow ending must leave it be.
const followerHold = createFollowerHold({
	push: (patch) => {
		syncDebugLog("live:hold", {
			flag: "liveGameInProgress" in patch ? patch.liveGameInProgress : "kept",
		});
		void toUI("updateLocal", [patch]);
	},
	ownLiveSimUnderway,
	// Anything that synced in during the playback repainted nothing (spoiler
	// gate); now that the show is over, paint it all.
	afterRelease: flushDeferredRefreshAfterLive,
});

// Release the hold this device took as a follower - if it is still the
// follow's to release.
const releaseFollowerHold = (how: string) => {
	syncDebugLog("live:hold-release", {
		how,
		gid: followedBroadcast?.gid,
		held: followerHold.isHeld(),
	});
	if (followerHold.release() === "kept-for-own-sim") {
		syncDebugLog("live:release-kept-for-own-sim", {
			how,
			liveSimGid: local.liveSimGid,
		});
	}
	recheckLiveSpoilers();
};

// Joins that failed to fetch a payload, per broadcast (keyed by startedAt).
// A failed join has no follow record to remember itself by, so this is what
// stops the next heartbeat - 400ms away - from reading as a brand new
// broadcast and starting the whole thing over. See MAX_JOIN_ATTEMPTS for what
// that loop looked like on screen. Bounded because startedAt is a clock value
// and a long session would otherwise accumulate one entry per broadcast.
const joinFailures = new Map<number, number>();
const MAX_REMEMBERED_JOIN_FAILURES = 8;

const noteJoinFailure = (startedAt: number): number => {
	const attempts = (joinFailures.get(startedAt) ?? 0) + 1;
	// Delete first so re-inserting refreshes this entry's place in the eviction
	// order - the one we just touched must not be the one evicted.
	joinFailures.delete(startedAt);
	joinFailures.set(startedAt, attempts);
	while (joinFailures.size > MAX_REMEMBERED_JOIN_FAILURES) {
		const oldest = joinFailures.keys().next().value;
		if (oldest === undefined) {
			break;
		}
		joinFailures.delete(oldest);
	}
	return attempts;
};

const unfreezeFollower = () => {
	if (followerHold.isHeld()) {
		releaseFollowerHold("join-failed");
	}
};

// A league-mate's live result held until its broadcast is watched here - see
// createLiveResultWait.
const isWatchingABroadcast = () =>
	followedBroadcast !== undefined &&
	!followedBroadcast.over &&
	!followedBroadcast.left;
// How long after a league-mate's live sim its broadcast can still be on its
// way (ms): it goes live only once the whole play-by-play has uploaded.
const BROADCAST_LEAD_MS = 2 * 60 * 1000;
// (Without the follower hold: a league mate's game nobody here is watching
// says nothing in the header, and freezes nothing. The wait only keeps its
// result out of sight - the spoiler gate's `watching` set, and a repaint
// held - for the few seconds till the game's broadcast is in the room, where
// the room gate takes over: see handleLiveGames. Alex, 2026-11-24: "Live game
// in progress" is for the one playing it or watching it.)
const liveResultWait = createLiveResultWait({
	take: () => {},
	release: () => {},
	isFollowing: (gid) => followedBroadcast?.gid === gid,
	isWatching: isWatchingABroadcast,
	worthWaiting: (gid, liveAt) => {
		const game = roomLiveGames.get(gid);
		if (game) {
			return !game.gameOver && game.expiresAt >= roomNow();
		}
		// (Its broadcast came and went: nothing left to wait for.)
		return !endedLiveGids.has(gid) && roomNow() - liveAt < BROADCAST_LEAD_MS;
	},
	log: syncDebugLog,
});
const settleAwaitedLiveResult = liveResultWait.settle;

// The games whose finals the score bar and the ticker must not show yet (see
// util/liveSpoilers.ts): this device's own live sim; the broadcast it is in,
// or is being asked about, till it plays out here; whatever broadcast the room
// has running, watched here or not - walking out of a game shows the rest of
// the league again, not that game's final; and a result held for a broadcast
// still on its way. Asked of the data, not of the liveGameInProgress flag, so
// nothing that drops the flag early can put a final in the bar.
//
// And every game a league mate is playing live, watched here or not: until it
// is over on the screen playing it, it is a game in progress on every device
// (`room` - see util/liveGameGate.ts for what that hides, and for when a
// regular season day simmed past it shows it after all).
setLiveSpoilerProvider(() => {
	const watching = new Set<number>();
	if (local.liveSimGid !== undefined) {
		watching.add(local.liveSimGid);
	}
	const f = followedBroadcast;
	if (f && !f.over) {
		watching.add(f.gid);
	}
	for (const gid of liveResultWait.awaitedGids()) {
		watching.add(gid);
	}
	const room = new Set<number>();
	const now = roomNow();
	const wokeAt = wakeClock.wokeAt();
	for (const game of roomLiveGames.values()) {
		if (roomGameLive(game, now, wokeAt)) {
			room.add(game.gid);
		}
	}
	return { watching, room };
});
// And the games on the league's clock, which no device's screen is playing
// (util/clockGames.ts).
setLiveClockProvider(liveClockGids);

// Repaint the bars whenever that set changes: a final goes in once its game
// has played out, and comes out again if a broadcast turns out to be live for
// it (a result that landed before its broadcast was known here).
let lastLiveSpoilers = "";

// The phase the screen has (the header's phase, the UI's copy every page and
// menu reads), as liveGameGate.ts says to show it now: the one a live game
// tipped off in while it is on - its tip-off may have ended the season - and
// the real one again at its final. Also when the result was here before the
// game was known to be live (this device opened mid game).
const repaintPhaseShown = async () => {
	const phase = await getPhaseShown();
	await toUI("setGameAttributes", [{ phase }, undefined]);
	await updatePhase();
};

// Holding this device's pushes while it is in a live game (see
// liveHoldLease.ts): its own live sim, from the click to the end of its
// playback; a league mate's broadcast it is in, or being asked about, till it
// plays out here or it walks out; a league mate's result held for a broadcast
// still on its way. The same games the spoiler gate keeps out of the app.
// One lease per connection, kept up by the health tick and by every change
// of what the spoiler gate holds.
let liveHoldLease: ReturnType<typeof createLiveHoldLease> | undefined;
const inALiveGame = () =>
	ownLiveSimUnderway() ||
	(followedBroadcast !== undefined && !followedBroadcast.over) ||
	liveResultWait.pending();
// (Off for a day, 2026-11-17: the league's phones went a whole playoff day
// without a push - a device closed mid game was never told to let its parked
// pushes go. Back on with a release that doesn't wait on the device: a hold
// lapses ten minutes after it was last kept up and lasts 45 at the most, and
// the function sends what it held for a lapsed one on its own, every few
// minutes - see releaseLapsedHolds in functions/index.js.)
export const PUSH_HOLD_ON = true;
const HEARD_MS = 60_000;
// Whether there's been word of the game this device is in lately: from its own
// page playing it, or from whoever's it is.
const liveGameIsOn = () => {
	const f = followedBroadcast;
	return (
		(activeBroadcast !== undefined &&
			roomNow() - activeBroadcast.beatAt < HEARD_MS) ||
		(f !== undefined &&
			!f.over &&
			(f.ended
				? Date.now() - (f.aliveAt ?? 0) < HEARD_MS
				: roomNow() < f.expiresAt))
	);
};
const syncLiveHold = () => {
	const f = followedBroadcast;
	liveHoldLease?.sync(
		PUSH_HOLD_ON && inALiveGame(),
		liveGameIsOn(),
		local.liveSimGid ??
			(f && !f.over ? f.gid : [...liveResultWait.awaitedGids()][0]),
	);
};

// Whether any of these games is being played live on a screen in the room, for
// the notifications that would give it away (lateNotices.ts): what the pages
// here go by. (One on the league's clock has a time of its own to wait for;
// and before the room has said which games are live, any can be.)
let liveGamesKnown = false;
const isLiveInRoom = (gids: readonly number[]) => {
	if (!liveGamesKnown) {
		return true;
	}
	const live = liveSpoilerGids();
	return gids.some((gid) => live.has(gid) && !liveClockGame(gid));
};
export const recheckLiveSpoilers = (force = false) => {
	syncLiveHold();
	// (A pop-up held for a game now over goes up - liveNotifications.ts.)
	void releaseHeldNotifications().catch(() => {});
	// (And a notification.)
	getSyncEngine()?.lateNotices.recheck();
	// (The header's live scores drop a game whose screen went quiet.)
	pushLiveGames();
	const key = [...liveSpoilerGids()].sort((a, b) => a - b).join(",");
	if (key === lastLiveSpoilers && !force) {
		return;
	}
	const gone = lastLiveSpoilers
		.split(",")
		.some((gid) => gid !== "" && !key.split(",").includes(gid));
	lastLiveSpoilers = key;
	syncDebugLog("live:spoilers", { gids: key });
	if (gone) {
		// (Somebody's notifications may be waiting for that one.)
		getSyncEngine()?.lateNotices.look(true);
	}
	if (local.leagueLoaded) {
		void initUILocalGames().catch(() => {});
		// (And the header's date: a playoff game's night stays today till it
		// is over - see nightShown.)
		void updatePlayMenu().catch(() => {});
		void repaintPhaseShown().catch(() => {});
		// (A ready-up for a phase the game's tip-off moved on to comes back
		// at its final - see draftReady.ts.)
		nudgeDraftReady();
		// Pages showing a game as in progress (or not) redo it, and a phase
		// change held for a playoff game played live goes in at its final.
		void toUI("realtimeUpdate", [["liveGames"]]).catch(() => {});
		flushDeferredRefreshAfterLive();
		scheduleGlance(getSyncEngine()?.isAuthority() ? "mine" : "level");
	}
};
// (Any game still on in the room: the regular season's last one too, whose
// tip-off ended the regular season.)
setPhasePaintHold(() => {
	const now = roomNow();
	const wokeAt = wakeClock.wokeAt();
	for (const game of roomLiveGames.values()) {
		if (roomGameLive(game, now, wokeAt)) {
			return true;
		}
	}
	// (One on the clock can still be on when its day has ended, and the
	// regular season with it.)
	const phase = g.get("phase");
	return liveClockGames().some(({ playoffs }) =>
		playoffs ? phase > PHASE.PLAYOFFS : phase >= PHASE.PLAYOFFS,
	);
});
setLiveResultNotice((gid, liveAt) => {
	// (This device's own, played by the league's server: gameOnServer.ts.)
	if (gid !== local.liveSimGid) {
		liveResultWait.notice(gid, liveAt);
	}
	recheckLiveSpoilers();
});

// The apply layer asks this before repainting: remote data landing while this
// device is watching a broadcast - or holding a league-mate's live result for
// one - must not spoil the game mid-playback.
// (Not one on today's page: the rest of the night goes on around it, its
// finals coming in - and the game itself is still to come on that page till
// it has been played out here, see liveSpoilerGids.)
setLiveWatchGate(
	() =>
		(!allLiveOpen &&
			((followedBroadcast !== undefined && !followedBroadcast.over) ||
				followerHold.isHeld())) ||
		liveResultWait.pending(),
);

// The live games there are, this device's own with them, for who is watching
// each (see liveWatchers.ts). Re-stated on every health tick.
let lastLiveGids = "";
const syncLiveWatching = (force = true) => {
	const gids = liveGamesUp.map(({ gid }) => gid);
	if (activeBroadcast) {
		gids.push(activeBroadcast.gid);
	}
	const key = gids.join();
	if (force || key !== lastLiveGids) {
		lastLiveGids = key;
		noteLiveGames(gids);
	}
};

// The follower's live game page declared the playback over (final play reached,
// or the user left the page - the same two moments the local device unlocks).
// Release the visual gate NOW instead of waiting for the broadcaster to leave
// their screen, so the box score header and everything else deferred paints the
// moment the game goes final here. Strict gid match: a replay of some other
// game ending in another tab must not unlock a broadcast still playing.
export const markFollowedBroadcastOver = (gid?: number) => {
	if (
		followedBroadcast === undefined ||
		followedBroadcast.over ||
		gid === undefined ||
		followedBroadcast.gid !== gid
	) {
		return;
	}
	followedBroadcast.over = true;
	followerHold.markOver();
	settleAwaitedLiveResult(gid);
	syncDebugLog("live:watch-over", { gid });
	recheckLiveSpoilers();
};

// The page of a watch whose broadcast ended mid-game is playing the rest on by
// itself: still a game in progress on this screen, so the hold and the bars'
// guard stay up for it (checkStrandedLiveFlag would otherwise take them down
// as a page that never opened).
export const noteLiveWatchAlive = (gid?: number) => {
	const f = followedBroadcast;
	if (f && gid !== undefined && f.gid === gid && !f.over) {
		f.aliveAt = Date.now();
	}
};

// The followed broadcast's game payload, kept for the liveGame view to serve on
// ANY load of the page while the broadcast is live - the navigation that
// delivers it through the router can be silently dropped when the follower is
// already parked on the live game page (same-URL refreshes queue behind other
// updates and a navigation clears the queue), and that stale-props remount once
// produced a 206-point box score of two games merged. Cleared when the
// broadcast ends.
let followedBroadcastPayload:
	| { startedAt: number; gid: number; playByPlay: any[]; boxScore: any }
	| undefined;

export const getFollowedBroadcastPayload = () =>
	shouldServeFollowedPayload(followedBroadcast, ownLiveSimUnderway())
		? followedBroadcastPayload
		: undefined;

// The payload of the broadcast this device is being ASKED to watch, fetched
// while it is asked (see prefetchOffered) - so the page can stage its 3D court
// before the answer, and a "Watch" starts the game instead of a minute of
// staging (see liveFollowPreview). Never served to the live game page itself:
// a "No" must not open the game.
export const getOfferedBroadcastPayload = () =>
	followedBroadcast?.offered &&
	!followedBroadcast.left &&
	followedBroadcastPayload?.startedAt === followedBroadcast.startedAt
		? followedBroadcastPayload
		: undefined;

// The latest broadcast SOMEONE ELSE has live (own echoes filtered out). This is
// what the header pill offers to rejoin, and what a starting broadcast checks so
// it never overwrites one already running on the room's one doc.
let roomBroadcastMeta: LiveBroadcastMeta | undefined;

// Every game league mates are playing live right now, by gid - several can be
// on at once (each league mate can play their own). roomBroadcastMeta above is
// the one of them this device follows or is asked about (see chooseFocusGame);
// the rest are on the header's live scores.
let roomLiveGames = new Map<number, LiveBroadcastMeta>();
// Every live game doc last delivered, own and long dead included (see
// clearDeadLiveGames).
let lastLiveGameMetas: LiveBroadcastMeta[] = [];
// The focus last handed to handleLiveBroadcastMeta: a delivery that changed
// some other game's doc is no news about this one.
let lastHandledFocus: LiveBroadcastMeta | undefined;
// Games already offered here, joined or walked out of (by startedAt): never
// offered again. Bounded, like joinFailures.
const answeredBroadcasts = new Set<number>();
const noteAnswered = (startedAt: number) => {
	answeredBroadcasts.delete(startedAt);
	answeredBroadcasts.add(startedAt);
	while (answeredBroadcasts.size > 32) {
		const oldest = answeredBroadcasts.values().next().value;
		if (oldest === undefined) {
			break;
		}
		answeredBroadcasts.delete(oldest);
	}
};
// Games whose broadcast came and went while this device was connected.
const endedLiveGids = new Set<number>();

// A room game quiet past a watch's wait is over here for good (see
// createRoomLiveCheck).
const HEARING_ROOM_MS = 30_000;
const roomLiveCheck = createRoomLiveCheck(
	() =>
		currentTransport !== undefined &&
		Date.now() - currentTransport.getLastContactAt() < HEARING_ROOM_MS,
	(game) => {
		syncDebugLog("live:room-game-given-up", { gid: game.gid });
	},
);
// (Nor is one from before the league was rewound: it isn't in it any more.)
const roomGameLive: typeof roomLiveCheck.isLive = (game, ...when) =>
	game.startedAt > (leagueServer()?.rewound?.at ?? 0) &&
	roomLiveCheck.isLive(game, ...when);

// Show/clear the header pill. Its whole job is "a game is being simmed live,
// click to watch" - so it is only up for a broadcast this device is NOT inside:
// after saying no to one or walking out of it. While watching, it would point
// at the game already on screen.
const setWatchablePill = (meta: LiveBroadcastMeta | undefined) => {
	void toUI("updateLocal", [
		{
			mpLiveWatchable: meta
				? {
						gid: meta.gid,
						byName: meta.byName,
						label: meta.label ?? "",
						startedAt: meta.startedAt,
					}
				: undefined,
		},
	]);
};

// Show/clear the "Watch PHO @ DAL live?" popup (see offerBroadcast). Kept up
// with the broadcast's view too: a 3D one is staged here while it asks.
const setLiveOffer = (meta: LiveBroadcastMeta | undefined) => {
	void toUI("updateLocal", [
		{
			mpLiveOffer: meta
				? {
						gid: meta.gid,
						byName: meta.byName,
						label: meta.label ?? "",
						startedAt: meta.startedAt,
						view: meta.view,
					}
				: undefined,
		},
	]);
};

// The popup is no longer asking: answered, or overtaken (a live sim of this
// device's own, the broadcast vanishing).
const withdrawOffer = () => {
	if (followedBroadcast?.offered) {
		followedBroadcast.offered = false;
		setLiveOffer(undefined);
	}
};

// "PHO @ DAL", for the header pill on every other device. teams[0] is home in
// ZenGM; the visitor is named first the way a scoreboard names it.
const broadcastLabel = async (boxScore: any): Promise<string> => {
	try {
		// (By tid, so a school's game is named too: the teams store's list is
		// the pro league's.)
		const abbrev = async (tid: unknown) =>
			typeof tid === "number"
				? ((await idb.cache.teams.get(tid))?.abbrev ?? "")
				: "";
		const away = await abbrev(boxScore?.teams?.[1]?.tid);
		const home = await abbrev(boxScore?.teams?.[0]?.tid);
		return away && home ? `${away} @ ${home}` : "";
	} catch {
		return "";
	}
};

// Start broadcasting a live sim to the room. No-op unless connected (so a
// single-player live sim never touches the cloud).
//
// EVERY live sim is the room's live sim. It does not matter who ran it - the
// person in charge of simming working through the schedule, or anyone else
// live-simming their own game - every other device is asked whether to watch
// it, and anyone who turns it down or leaves can pick it back up from the
// header's live scores. (An earlier version made the own-game sims opt-in, so
// they only ever put a pill up. That split meant the same event produced two
// different experiences depending on which device happened to be in charge.)
//
// And several can be on at once: each game has its own doc and payload (see
// publishLiveGame), so a league mate playing their game while yours is on is
// broadcast too, rather than kept local for want of the room's one slot - which
// used to leave it unwatchable and its final in plain sight everywhere else.
//
// The play-by-play + a snapshot of the game record go out ONCE as payload
// chunks; the moving cursor is heartbeated separately (updateLiveBroadcast).
export const startLiveBroadcast = async (gid: number, playByPlay: any[]) => {
	const engine = getSyncEngine();
	const transport = currentTransport;
	if (
		!engine ||
		!transport ||
		!transport.publishLiveGame ||
		!transport.publishLiveGameData
	) {
		return;
	}

	try {
		// The follower rebuilds the live sim from this exact game record (the same
		// one liveGame.ts would load from idb), so include it in the payload rather
		// than depend on the separate changeset sync having landed the game row yet.
		const boxScore = await idb.merged.games.get(gid);
		if (!boxScore) {
			return;
		}

		// (Games left behind - somebody's lost connection - out of the way.)
		startingLiveGid = gid;
		void sweepLiveGames();

		// (With the game's men at tip-off, and how this device stages it - see
		// courtRatings.ts: the follower stages the same game, whatever its own
		// copy of the league says, and before its replay row syncs in.)
		const frozenRatings =
			__SPORT === "basketball" ? await frozenRatingsOf(gid) : undefined;
		const serialized = serializeChangeset({
			boxScore: frozenRatings ? { ...boxScore, frozenRatings } : boxScore,
			playByPlay,
		});
		const chunkCount = await transport.publishLiveGameData(gid, serialized);

		const startedAt = roomNow();
		const byName = engine.localName;
		const tids: [number, number] | undefined =
			typeof boxScore.teams?.[0]?.tid === "number" &&
			typeof boxScore.teams?.[1]?.tid === "number"
				? [boxScore.teams[0].tid, boxScore.teams[1].tid]
				: undefined;
		const broadcast = {
			gid,
			startedAt,
			chunkCount,
			byName,
			label: await broadcastLabel(boxScore),
			tids,
			day: typeof boxScore.day === "number" ? boxScore.day : undefined,
			playoffs: boxScore.playoffs === true,
			beatAt: startedAt,
			liveUntil: 0,
			code: currentCode,
			lid: connectedLid,
		};
		activeBroadcast = broadcast;
		startingLiveGid = undefined;
		syncLiveWatching();

		// Scope chat to THIS broadcast and wipe the room's chat doc, so last
		// game's conversation cannot appear over this one.
		await beginLiveChat(gid, startedAt, true);

		// Payload is written; now the meta doc says active so followers react.
		const expiresAt = roomNow() + LIVE_BROADCAST_LEASE_MS;
		await transport.publishLiveGame(gid, {
			...liveGameIdentity(broadcast),
			cursor: 0,
			paused: false,
			speed: 7,
			gameOver: false,
			expiresAt,
			// Until the simmer's first heartbeat says otherwise.
			view: "classic",
		});
		broadcast.liveUntil = Math.max(broadcast.liveUntil, expiresAt);

		// Tell our own UI it's broadcasting, so the LiveGame view heartbeats the
		// cursor and shows the "broadcasting" banner.
		void toUI("updateLocal", [
			{
				mpLiveBroadcast: {
					active: true,
					gid,
					byName,
					isBroadcaster: true,
					startedAt,
					cursor: 0,
					paused: false,
					gameOver: false,
				},
			},
		]);
	} catch (error) {
		console.error("startLiveBroadcast failed", error);
	} finally {
		if (startingLiveGid === gid) {
			startingLiveGid = undefined;
		}
	}
};

// What says which game a live game doc is, written whole: at the start, and
// again when a broadcast is picked back up after a reconnect (the doc may
// have been cleared meanwhile, and a heartbeat alone makes no game of it).
const liveGameIdentity = (broadcast: NonNullable<typeof activeBroadcast>) => ({
	active: true,
	gid: broadcast.gid,
	byName: broadcast.byName,
	label: broadcast.label,
	startedAt: broadcast.startedAt,
	chunkCount: broadcast.chunkCount,
	tids: broadcast.tids,
	day: broadcast.day,
	playoffs: broadcast.playoffs,
});

// This device's own game, back from a reconnect to the same room part way
// through it: still the room's live game if the room has not called it over
// meanwhile (heartbeats go on from here, the final and the clear at the end
// with them). Otherwise it is over for everyone already, and the broadcast
// ends here too - the page plays on, on this screen only.
const resumeLiveBroadcast = async (transport: FirebaseTransport) => {
	const broadcast = activeBroadcast;
	if (!broadcast || !transport.publishLiveGame) {
		return;
	}
	if (!broadcastStillLiveAfterReconnect(broadcast.liveUntil, roomNow())) {
		syncDebugLog("live:broadcast-over-after-reconnect", {
			gid: broadcast.gid,
			quietMs: roomNow() - broadcast.liveUntil,
		});
		await endLiveBroadcast();
		return;
	}
	syncDebugLog("live:broadcast-kept-across-reconnect", { gid: broadcast.gid });
	const expiresAt = roomNow() + LIVE_BROADCAST_LEASE_MS;
	try {
		await transport.publishLiveGame(broadcast.gid, {
			...liveGameIdentity(broadcast),
			expiresAt,
		});
		broadcast.liveUntil = Math.max(broadcast.liveUntil, expiresAt);
	} catch {
		// The page's next heartbeat tries again; the sweep backs it up.
	}
};

// LIVE GAMES LEFT BEHIND (see liveGameLeftovers.ts). Every device, on the
// health tick and whenever the room's live games change.
const sweepLiveGames = createLiveGameSweep({
	transport: () => currentTransport,
	metas: () => lastLiveGameMetas,
	playingHere: (gid) => gid === startingLiveGid || gid === activeBroadcast?.gid,
	giveUp: (meta) => {
		if (roomLiveCheck.givenUp(meta.startedAt)) {
			return false;
		}
		roomLiveCheck.giveUp(meta);
		return true;
	},
	onCalledOver: () => {
		recheckLiveSpoilers();
	},
	log: syncDebugLog,
	now: roomNow,
});

// Heartbeat the broadcaster's playback position to the room. Called from the
// LiveGame view's heartbeat while broadcasting - on a change, at most a few
// times a second. Cheap merge write; no-op if we're not actually broadcasting.
// One at a time, the latest waiting (see createLatestOnlyQueue).
type LiveBeat = {
	cursor: number;
	paused: boolean;
	speed: number;
	gameOver: boolean;
	view?: string;
	sync?: Omit<LiveSync3D, "of">;
	score?: LiveScore;
};
const liveBeats = createLatestOnlyQueue<LiveBeat>();

export const updateLiveBroadcast = async (update: LiveBeat) => {
	const transport = currentTransport;
	const broadcast = activeBroadcast;
	if (broadcast) {
		// (The page is still playing it, connection or not.)
		broadcast.beatAt = roomNow();
	}
	if (!transport || !broadcast || !transport.publishLiveGame) {
		return;
	}

	// Mirror to our own UI first (instant, can't fail), then push to the cloud.
	void toUI("updateLocal", [
		{
			mpLiveBroadcast: {
				active: true,
				gid: broadcast.gid,
				byName: broadcast.byName,
				isBroadcaster: true,
				startedAt: broadcast.startedAt,
				cursor: update.cursor,
				paused: update.paused,
				gameOver: update.gameOver,
			},
		},
	]);

	await liveBeats.push(update, async (beat) => {
		// (Not once the broadcast is over, or onto a connection gone since.)
		if (activeBroadcast !== broadcast || currentTransport !== transport) {
			return;
		}
		const expiresAt = roomNow() + LIVE_BROADCAST_LEASE_MS;
		try {
			await transport.publishLiveGame(broadcast.gid, {
				active: true,
				cursor: beat.cursor,
				paused: beat.paused,
				speed: beat.speed,
				gameOver: beat.gameOver,
				expiresAt,
				view: beat.view,
				sync: beat.sync ? { ...beat.sync, of: broadcast.startedAt } : undefined,
				score: beat.score,
			});
			broadcast.liveUntil = Math.max(broadcast.liveUntil, expiresAt);
		} catch {
			// A dropped heartbeat is harmless - the next one re-stamps the lease.
		}
	});
};

// End the current broadcast (the simmer left the live game, or it's being torn
// down). Unlocks followers immediately and removes the payload. Idempotent.
export const endLiveBroadcast = async () => {
	const transport = currentTransport;
	const broadcast = activeBroadcast;
	activeBroadcast = undefined;
	// (A heartbeat still waiting would put the doc back after the clear.)
	liveBeats.clear();
	syncLiveWatching();

	void toUI("updateLocal", [{ mpLiveBroadcast: undefined }]);

	// Save the conversation into the replay before the room's copy goes away.
	// Broadcaster only: liveGamePlayByPlay is a synced store, so every watcher
	// writing its own copy would put several devices in a publish race over
	// one row.
	await persistLiveChatToReplay(broadcast !== undefined);

	if (!transport || !broadcast || !transport.clearLiveGame) {
		return;
	}
	try {
		await transport.clearLiveGame(broadcast.gid, broadcast.chunkCount);
	} catch (error) {
		console.error("endLiveBroadcast failed", error);
	}
};

// A followed game's payload: its own chunks, or the room's one shared set for
// a game broadcast by a device on an older build.
const fetchBroadcastPayload = (
	transport: FirebaseTransport,
	meta: LiveBroadcastMeta,
): Promise<string | undefined> | undefined =>
	meta.legacy
		? transport.fetchLiveBroadcastData?.(meta.chunkCount)
		: transport.fetchLiveGameData?.(meta.gid, meta.chunkCount);

// Handle one snapshot of the broadcast meta doc on a device that is NOT the
// broadcaster - i.e. drive the follower experience: navigate to the live game
// on a new broadcast, then keep the lockstep cursor flowing to the UI, and
// unlock when it ends.
// Join a broadcast: fetch its payload and navigate this device into the live
// game. Called the moment a new broadcast's meta appears, and again if someone
// who left rejoins from the header pill.
const followBroadcast = async (
	meta: LiveBroadcastMeta,
	transport: FirebaseTransport,
): Promise<boolean> => {
	const fromAll = allLiveOpen;
	const follow = {
		startedAt: meta.startedAt,
		gid: meta.gid,
		expiresAt: meta.expiresAt,
		heardAt: roomNow(),
	};
	followedBroadcast = follow;
	noteAnswered(meta.startedAt);
	// Accept only this broadcast's chat (the broadcaster does the clearing).
	void beginLiveChat(meta.gid, meta.startedAt, false);
	// Freeze the header score ticker right now - BEFORE the game result can sync
	// in - exactly like the simmer, whose liveGameInProgress is set before the
	// game is even written. The follower's own onLiveSimOver clears it at game
	// over, revealing the final score in the header just as it does for the simmer.
	// (For a late opt-in join the score may already be on screen; the freeze
	// still keeps the rest of the playback spoiler-consistent.)
	//
	// Only on the FIRST try at this broadcast, though. The freeze is what makes
	// the header say "Live game in progress", so freezing ahead of a fetch that
	// then fails is a visible flash; doing it on every retry is the flicker.
	// A retry that SUCCEEDS still freezes - just below, before it navigates.
	if ((joinFailures.get(meta.startedAt) ?? 0) === 0) {
		followerHold.take();
	}
	try {
		const serialized = await fetchBroadcastPayload(transport, meta);
		if (!serialized) {
			// Payload not fully there. Record the miss against this broadcast so
			// the heartbeats that follow retry a bounded number of times rather
			// than forever, and release the freeze if we took it.
			followedBroadcast = undefined;
			const attempts = noteJoinFailure(meta.startedAt);
			syncDebugLog("live:join-payload-missing", {
				gid: meta.gid,
				startedAt: meta.startedAt,
				chunkCount: meta.chunkCount,
				attempts,
			});
			unfreezeFollower();
			return false;
		}
		// (The Live Games page left meanwhile: see allLiveOpen.)
		if (fromAll && !allLiveOpen) {
			if (followedBroadcast === follow) {
				leaveLiveBroadcast(meta.gid);
			}
			return false;
		}
		const { boxScore, playByPlay } = deserializeChangeset(serialized);
		followedBroadcastPayload = {
			startedAt: meta.startedAt,
			gid: meta.gid,
			playByPlay,
			boxScore,
		};
		// Same navigation the simmer's own live sim uses, so the exact same view
		// path renders it. fromAction bypasses the deep-link guard; mpFollower
		// tells the view to use the payload's game record.
		//
		// (A retry skipped the freeze above; it's taken there, before anything can
		// paint the result behind the playback we are about to start.)
		if (!(await openFollowedGame(followedBroadcastPayload))) {
			return false;
		}
	} catch (error) {
		console.error("Failed to start following live broadcast", error);
		followedBroadcast = undefined;
		const attempts = noteJoinFailure(meta.startedAt);
		syncDebugLog("live:join-failed", {
			gid: meta.gid,
			startedAt: meta.startedAt,
			attempts,
			error: String(error),
		});
		unfreezeFollower();
		return false;
	}

	joinFailures.delete(meta.startedAt);
	pushFollowerState(meta);
	syncLiveWatching();
	return true;
};

// Push the live cursor/state so the LiveGame view seeks to the simmer's spot.
const pushFollowerState = (meta: LiveBroadcastMeta) => {
	void toUI("updateLocal", [
		{
			mpLiveBroadcast: {
				active: true,
				gid: meta.gid,
				byName: meta.byName,
				isBroadcaster: false,
				startedAt: meta.startedAt,
				cursor: meta.cursor,
				paused: meta.paused,
				gameOver: meta.gameOver,
				view: meta.view,
				// (Only this broadcast's: the doc can still hold the last one's.)
				sync: meta.sync?.of === meta.startedAt ? meta.sync : undefined,
				recvAt: meta.recvAt,
			},
		},
	]);
};

// A league-mate's live sim has started: ask whether to watch it rather than
// taking this device there. Its result is held back - the score bar, the
// ticker, everything a remote apply would repaint - until that is answered,
// the same hold a watch takes. The payload is fetched now, while there is one
// to fetch: the simmer leaving their game deletes it, and "Watch" still plays
// the game then, from the start.
const offerBroadcast = (
	meta: LiveBroadcastMeta,
	transport: FirebaseTransport,
) => {
	followedBroadcast = {
		startedAt: meta.startedAt,
		gid: meta.gid,
		expiresAt: meta.expiresAt,
		heardAt: roomNow(),
		offered: true,
	};
	noteAnswered(meta.startedAt);
	void beginLiveChat(meta.gid, meta.startedAt, false);
	followerHold.take();
	setLiveOffer(meta);
	prefetchOffered(meta, transport);
};

let offerFetch: Promise<void> | undefined;
const prefetchOffered = (
	meta: LiveBroadcastMeta,
	transport: FirebaseTransport,
) => {
	if (offerFetch || followedBroadcastPayload?.startedAt === meta.startedAt) {
		return;
	}
	offerFetch = (async () => {
		try {
			const serialized = await fetchBroadcastPayload(transport, meta);
			if (!serialized) {
				const attempts = noteJoinFailure(meta.startedAt);
				syncDebugLog("live:offer-payload-missing", {
					gid: meta.gid,
					startedAt: meta.startedAt,
					attempts,
				});
				return;
			}
			const { boxScore, playByPlay } = deserializeChangeset(serialized);
			if (followedBroadcast?.startedAt === meta.startedAt) {
				followedBroadcastPayload = {
					startedAt: meta.startedAt,
					gid: meta.gid,
					playByPlay,
					boxScore,
				};
			}
		} catch (error) {
			const attempts = noteJoinFailure(meta.startedAt);
			syncDebugLog("live:offer-fetch-failed", {
				gid: meta.gid,
				startedAt: meta.startedAt,
				attempts,
				error: String(error),
			});
		} finally {
			offerFetch = undefined;
		}
	})();
};

// Turned down (or there is nothing left to watch): the result may show, and
// the header pill is the way in while the game is still going.
const declineOffer = (offered: NonNullable<typeof followedBroadcast>) => {
	offered.left = true;
	offered.over = true;
	// No to one is no to all of them for now: whatever else is on is in the
	// header, not asked about one after another.
	for (const game of roomLiveGames.values()) {
		noteAnswered(game.startedAt);
	}
	if (offered.ended) {
		followedBroadcastPayload = undefined;
	}
	settleAwaitedLiveResult(offered.gid);
	releaseFollowerHold("offer-declined");
	const meta = roomBroadcastMeta;
	if (
		meta &&
		meta.active &&
		meta.startedAt === offered.startedAt &&
		!meta.gameOver &&
		meta.expiresAt > roomNow()
	) {
		setWatchablePill(meta);
	}
};

// The answer to "Watch PHO @ DAL live?".
export const answerLiveOffer = async (watch: boolean) => {
	const offered = followedBroadcast;
	if (!offered?.offered) {
		setLiveOffer(undefined);
		return;
	}
	withdrawOffer();
	if (!watch || ownLiveSimUnderway()) {
		declineOffer(offered);
		return;
	}

	// The payload may still be on its way.
	await offerFetch;
	if (followedBroadcast !== offered) {
		return;
	}
	const meta = roomBroadcastMeta;
	const live =
		meta !== undefined &&
		meta.active &&
		meta.startedAt === offered.startedAt &&
		meta.expiresAt > roomNow();
	const payload =
		followedBroadcastPayload?.startedAt === offered.startedAt
			? followedBroadcastPayload
			: undefined;
	if (payload) {
		const opened = await openFollowedGame(payload);
		if (live && opened) {
			pushFollowerState(meta);
		}
		return;
	}
	const transport = currentTransport;
	if (live && transport) {
		joinFailures.delete(meta.startedAt);
		await followBroadcast(meta, transport);
		return;
	}
	declineOffer(offered);
};

// A watch or offer of a league-mate's game holds the live flag: a live game
// page reporting some OTHER game over (a replay ending, the page this device
// was on when it said "Watch") must not clear it. See onLiveSimOver.
export const followerHoldsLiveFlag = () => followerHold.isHeld();

// The game this device was following isn't live any more: its broadcast is
// gone, or the league's clock has played it out.
const followedGameGone = () => {
	if (!followedBroadcast && !followerHold.isHeld()) {
		return;
	}
	// Still part way through it on this screen: the result stays hidden
	// until the page shows the final, which it goes straight on to.
	const watching = followedBroadcast;
	if (watching && !watching.over && !watching.left) {
		if (!watching.ended) {
			watching.ended = true;
			watching.endedAt = Date.now();
			syncDebugLog("live:broadcast-ended-mid-watch", {
				gid: watching.gid,
				offered: watching.offered === true,
			});
			// Still asked whether to watch it: there is nothing live left
			// to watch, so the question goes and the result shows.
			if (watching.offered) {
				withdrawOffer();
				declineOffer(watching);
				return;
			}
			followedBroadcastPayload = undefined;
			// Over on the simmer's screen, not on this one: the page plays
			// the rest on by itself, at its own pace (it remembers it was
			// following), and the hold stays up till it gets there.
			void toUI("updateLocal", [{ mpLiveBroadcast: undefined }]);
			armEndedWatchCap(watching);
		}
		return;
	}
	clearTimeout(endedWatchTimer);
	followedBroadcast = undefined;
	followedBroadcastPayload = undefined;
	releaseFollowerHold("broadcast-ended");
};

const handleLiveBroadcastMeta = async (
	meta: LiveBroadcastMeta | undefined,
	clientId: string,
	transport: FirebaseTransport,
) => {
	// Our own broadcast is driven locally (startLiveBroadcast / updateLiveBroadcast);
	// ignore the echo so we don't treat ourselves as a follower. Ours owning the
	// doc also means nobody else's is live, so the pill has nothing to offer.
	if (meta && meta.holderId === clientId) {
		roomBroadcastMeta = undefined;
		setWatchablePill(undefined);
		return;
	}

	// Still live, only quiet - its lease lapsed by this clock, and it is the one
	// this device is in: asleep here till just now, or the broadcaster's app is
	// in the background. Hold where it is (see QUIET_WATCH_MS); the health tick
	// lets go if it stays quiet.
	if (
		meta &&
		meta.active &&
		meta.expiresAt < roomNow() &&
		followedBroadcast?.startedAt === meta.startedAt &&
		!followIsOver(followedBroadcast)
	) {
		return;
	}

	// No live broadcast (ended, expired, or none): drop the pill, release any
	// follow we had, and unfreeze the header score ticker (liveGameInProgress) it
	// was watching under. Clear the freeze even if followedBroadcast is already
	// gone (a bailed follow attempt) so the banner can never get stranded on.
	if (!meta || !meta.active || meta.expiresAt < roomNow()) {
		roomBroadcastMeta = undefined;
		setWatchablePill(undefined);
		// (Nothing live left to show a result held for it.)
		liveResultWait.dropUnwatchable();
		followedGameGone();
		return;
	}

	roomBroadcastMeta = meta;
	if (followedBroadcast?.startedAt === meta.startedAt) {
		followedBroadcast.heardAt = roomNow();
	}
	// (Moved on to another game: one held for the last has no broadcast now.)
	liveResultWait.dropUnwatchable();

	// Whoever is simming it, the room watches it - see liveBroadcastFollow.ts
	// for the rules, why leaving has to survive the cursor heartbeats, and why a
	// device mid-live-sim of its OWN game is pilled rather than pulled.
	const action = decideFollowAction(
		meta,
		followedBroadcast,
		ownLiveSimUnderway(),
		joinFailures.get(meta.startedAt) ?? 0,
	);
	if (action === "offer") {
		setWatchablePill(undefined);
		if (followedBroadcast?.startedAt === meta.startedAt) {
			// Still waiting on an answer. Kept up (a tab opened since gets it
			// too), and the payload tried for again if it missed.
			followedBroadcast.expiresAt = meta.expiresAt;
			setLiveOffer(meta);
			prefetchOffered(meta, transport);
		} else {
			offerBroadcast(meta, transport);
		}
		return;
	}
	// Asked about one whose payload never came: not there to watch.
	if (action === "ignore" && followedBroadcast?.offered) {
		const offered = followedBroadcast;
		withdrawOffer();
		declineOffer(offered);
	}

	if (followedBroadcast) {
		followedBroadcast.expiresAt = meta.expiresAt;
	}
	// Still inside theirs as a live sim of this device's own got going: out.
	if (action !== "cursor" && ownLiveSimUnderway()) {
		stepOutForOwnSim();
	}
	setWatchablePill(action === "pill" ? meta : undefined);
	if (action === "cursor") {
		pushFollowerState(meta);
	}
};

// Every live game in the room, delivered whenever any of them changes. Kept
// (others' only - this device's own is driven locally) for the header's live
// scores and for what the score bars and pages leave out; and the one this
// device follows, or should be asked about, goes through the single-follow
// rules above exactly as the room's one broadcast used to.
const handleLiveGames = async (
	metas: LiveBroadcastMeta[],
	clientId: string,
	transport: FirebaseTransport,
) => {
	lastLiveGameMetas = metas;
	const next = new Map<number, LiveBroadcastMeta>();
	for (const meta of metas) {
		// (Not one given up on here that came back: over is over.)
		if (meta.holderId !== clientId && !roomLiveCheck.givenUp(meta.startedAt)) {
			next.set(meta.gid, meta);
		}
	}
	for (const gid of roomLiveGames.keys()) {
		if (!next.has(gid)) {
			endedLiveGids.add(gid);
			if (endedLiveGids.size > 32) {
				const oldest = endedLiveGids.values().next().value;
				if (oldest !== undefined) {
					endedLiveGids.delete(oldest);
				}
			}
		}
	}
	for (const gid of next.keys()) {
		endedLiveGids.delete(gid);
	}
	roomLiveGames = next;

	// A result held for its broadcast is the room's to hide now (see
	// liveResultWait): what the regular season shows once the league plays
	// past it, nothing frozen meanwhile.
	let settled = false;
	for (const gid of liveResultWait.awaitedGids()) {
		if (next.has(gid)) {
			liveResultWait.settle(gid);
			settled = true;
		}
	}
	if (settled) {
		flushDeferredRefreshAfterLive();
	}

	// (In one on the league's clock: what league mates' broadcasts do is
	// nothing to it.)
	const inClockGame =
		followedBroadcast?.clock !== undefined && isWatchingABroadcast();
	const focus = inClockGame
		? undefined
		: chooseFocusGame(
				[...next.values()],
				followedBroadcast,
				answeredBroadcasts,
				roomNow(),
			);
	if (!inClockGame && (focus !== lastHandledFocus || focus === undefined)) {
		const was = lastHandledFocus;
		lastHandledFocus = focus;
		if (focus !== undefined || was !== undefined || followedBroadcast) {
			await handleLiveBroadcastMeta(focus, clientId, transport);
		}
	}
	pushLiveGames();
	// (A game left behind, looked into the moment it is heard of.)
	void sweepLiveGames();
};

// The header's live scores and the schedules' LIVE: every league mate's game
// still being played (none once it is over on the screen playing it), and the
// ones on the league's clock.
let lastLiveGamesPushed = "";
let lastGoingInPushed: Record<number, LiveGameGoingIn> | undefined;
const liveRows = createLiveRows({
	getRow: (gid) => idb.merged.games.get(gid),
	getGoingIn: gamesGoingIn,
	onLoaded: () => {
		pushLiveGames();
	},
});
let liveRowsLid: number | undefined;
// The games up there now, as last worked out.
let liveGamesUp: readonly MpLiveGame[] = [];
const withFacts = (game: MpLiveGame): MpLiveGame => {
	const book = liveRows.book(game.gid);
	return book && game.score
		? {
				...game,
				facts: liveFacts(book, game.score),
				quality: liveRows.goingIn()[game.gid]?.quality,
			}
		: game;
};
const pushLiveGames = () => {
	const now = roomNow();
	const wokeAt = wakeClock.wokeAt();
	const f = followedBroadcast;
	const watchingNow = f !== undefined && !f.offered && !f.over && !f.left;
	const mates: MpLiveGame[] = [...roomLiveGames.values()]
		.filter((game) => roomGameLive(game, now, wokeAt))
		.sort((a, b) => b.startedAt - a.startedAt)
		.map((game) => ({
			gid: game.gid,
			byName: game.byName,
			label: game.label ?? "",
			startedAt: game.startedAt,
			tids: game.tids,
			score: game.score,
			paused: game.paused,
			gameOver: game.gameOver,
			stalled: game.expiresAt < now,
			watching: watchingNow && f.startedAt === game.startedAt,
		}));
	const games = local.leagueLoaded
		? [
				...mates,
				// (On the second, watching one too: the plays of that one come
				// up a few times a second, and the page has enough to draw.)
				...clockGamesShown(
					liveClockGames(),
					Math.floor(roomNow() / 1000) * 1000,
					watchingNow && f.clock ? f.gid : undefined,
				),
			]
		: mates;
	const lid = g.get("lid");
	if (!local.leagueLoaded || lid !== liveRowsLid) {
		liveRowsLid = lid;
		liveRows.clear();
	}
	if (local.leagueLoaded) {
		liveRows.want(games.map(({ gid }) => gid));
	}
	liveGamesUp = games;
	syncLiveWatching(false);
	const mpLiveGames = games.map(withFacts);
	const key = JSON.stringify(mpLiveGames);
	if (key === lastLiveGamesPushed) {
		return;
	}
	lastLiveGamesPushed = key;
	// (What they went in with is sent once: a network's logo is a picture.)
	const mpLiveGamesGoingIn = liveRows.goingIn();
	const goingInNew = mpLiveGamesGoingIn !== lastGoingInPushed;
	lastGoingInPushed = mpLiveGamesGoingIn;
	void toUI("updateLocal", [
		goingInNew ? { mpLiveGames, mpLiveGamesGoingIn } : { mpLiveGames },
	]);
};

// (What the Sportsbook makes its live lines from.)
setLiveScreen({
	games: () =>
		liveGamesUp.map(({ gid, score, stalled, gameOver }) => ({
			gid,
			score,
			off: stalled || gameOver,
		})),
	book: (gid) => liveRows.book(gid),
});

// Whether the header has this game as being played live.
export const isLiveGameUp = (gid: number) =>
	liveGamesUp.some((game) => game.gid === gid);

// The box score of one of them at this score, the one on the screen asking
// (else the latest). Undefined: it isn't one, or kept no times.
export const liveBoxAt = ({
	gid,
	score = liveGamesUp.find((game) => game.gid === gid)?.score,
}: {
	gid: number;
	score?: LiveScore;
}): LiveBox | undefined => {
	const book = liveRows.book(gid);
	return book && score ? liveBox(book, score) : undefined;
};

// The playoffs do not move on to the next day while a game is being played
// live anywhere in the room: the next day's games are what give a series away
// (and in the regular season, a day simmed past a live game just shows its
// final to whoever isn't watching it). Undefined: nothing in the way.
const liveDayHold = (): (LiveHold & { label: string }) | undefined => {
	// (Only ever a hold on what is shown: on any trouble here the league goes
	// on rather than wait on nothing.)
	try {
		const now = roomNow();
		const wokeAt = wakeClock.wokeAt();
		const inPlayoffs = g.get("phase") === PHASE.PLAYOFFS;
		const inRoom = [...roomLiveGames.values()].filter((game) =>
			roomGameLive(game, now, wokeAt),
		);
		const label = liveGameHold({
			inPlayoffs,
			own: activeBroadcast,
			liveSimGid: local.liveSimGid,
			now,
			games: inRoom,
			isLive: () => true,
		});
		if (label !== undefined) {
			return {
				label,
				byHand: [
					...inRoom.map(({ gid }) => gid),
					...(local.liveSimGid !== undefined ? [local.liveSimGid] : []),
				],
			};
		}
		const onClock = liveClockGames().filter(
			(game) => inPlayoffs || game.playoffs,
		);
		if (onClock.length === 0) {
			return undefined;
		}
		const name = clockGameLabel(onClock[0]!);
		return {
			label: name ? `${name} (live)` : "A live game",
			till: Math.max(...onClock.map(({ endsAt }) => endsAt)),
		};
	} catch (error) {
		console.error("Live game hold check failed", error);
		return undefined;
	}
};
export const liveGameHoldingDay = () => liveDayHold()?.label;
setLiveHoldHook(liveDayHold);

// The follower's live game page is gone - the Leave button, or any other way
// off the page. Remembered against THIS broadcast so the next cursor heartbeat
// (400ms away) doesn't march them straight back in, and the pill takes over as
// the way back. Releases the spoiler hold the same as reaching the final play:
// results appear immediately, which is the deliberate trade for going and doing
// something else.
export const leaveLiveBroadcast = (gid?: number) => {
	if (
		followedBroadcast === undefined ||
		gid === undefined ||
		followedBroadcast.gid !== gid ||
		followedBroadcast.left
	) {
		return;
	}
	followedBroadcast.left = true;
	followedBroadcast.over = true;
	settleAwaitedLiveResult(gid);
	releaseFollowerHold("left");
	if (
		roomBroadcastMeta &&
		roomBroadcastMeta.active &&
		!roomBroadcastMeta.gameOver &&
		roomBroadcastMeta.expiresAt > roomNow()
	) {
		setWatchablePill(roomBroadcastMeta);
	}
};

// Out of the broadcast this device is following, because a live sim of its
// own is starting: the same as walking out (Leave) - the follow is remembered
// as left so no heartbeat steps this page on through their game, and the pill
// offers the way back - except that the spoiler freeze is the local sim's now.
const stepOutForOwnSim = () => {
	if (!followedBroadcast || followedBroadcast.left) {
		return;
	}
	syncDebugLog("live:step-out-for-own-sim", {
		gid: followedBroadcast.gid,
		startedAt: followedBroadcast.startedAt,
	});
	withdrawOffer();
	followedBroadcast.left = true;
	followedBroadcast.over = true;
	releaseFollowerHold("own-live-sim");
	// (Whether or not the hold was still this follow's to release, its game
	// must not stay on as the broadcast this page follows.)
	void toUI("updateLocal", [{ mpLiveBroadcast: undefined }]);
	if (
		roomBroadcastMeta &&
		roomBroadcastMeta.active &&
		!roomBroadcastMeta.gameOver &&
		roomBroadcastMeta.expiresAt > roomNow()
	) {
		setWatchablePill(roomBroadcastMeta);
	}
};

// A request to watch one of this device's own games live has come in: from
// now until it is answered, this device counts as mid-way through a live sim
// of its own (never pulled into a league-mate's), and any broadcast it is
// inside is stepped out of. Returns the call to make when the request is done -
// by then a sim that went ahead holds things on its own (liveSimGid), and one
// that was refused leaves nothing to hold.
export const beginOwnLiveSimRequest = (): (() => void) => {
	ownLiveSimRequests += 1;
	stepOutForOwnSim();
	syncLiveHold();
	let done = false;
	return () => {
		if (done) {
			return;
		}
		done = true;
		ownLiveSimRequests = Math.max(0, ownLiveSimRequests - 1);
		// Refused, or bailed on before it played: nothing owns the spoiler
		// freeze a follow it stepped out of had taken.
		if (!ownLiveSimUnderway() && !followerHold.isHeld()) {
			void toUI("updateLocal", [{ liveGameInProgress: false }]);
		}
	};
};

// The header pill was clicked: (re)join the broadcast currently live. Rejoining
// after walking out reuses the cached payload and drops straight back in at the
// simmer's current spot.
// A Watch or Sim of the very game a league-mate is simming live right now
// (never this device's own broadcast - see handleLiveBroadcastMeta): see
// mateLiveCall.
export const mateLiveCallFor = (
	name: string,
	gid: unknown,
): { action: "join" | "refuse"; byName: string } | undefined => {
	const meta = typeof gid === "number" ? roomLiveGames.get(gid) : undefined;
	const action = mateLiveCall(name, gid, meta, roomNow());
	if (action && meta) {
		return { action, byName: meta.byName };
	}
	// (Watch, on a page from before it tipped: on the league's clock now.)
	return name === "liveGame" &&
		typeof gid === "number" &&
		liveClockGame(gid) !== undefined
		? { action: "join", byName: "" }
		: undefined;
};

// Out of whatever this device is following, but for the one it's going to.
const leaveOtherFollow = (startedAt: number) => {
	const f = followedBroadcast;
	if (!f || f.startedAt === startedAt) {
		return;
	}
	if (f.offered) {
		withdrawOffer();
		declineOffer(f);
	} else if (!f.left) {
		leaveLiveBroadcast(f.gid);
	}
	clearTimeout(endedWatchTimer);
	followedBroadcast = undefined;
	followedBroadcastPayload = undefined;
};

// WATCHING ON TODAY'S PAGE (ui LiveGame/AllLive.tsx), on this device: a game
// joined there plays there, whichever way it was gone to. And one still being
// fetched as it is stopped isn't opened after all: it goes from game to game
// by itself, and nobody asked to be taken back.
let allLiveOpen = false;
// The tab it is up in: no other is taken from game to game.
let allLiveTab: Conditions = {};
export const setAllLiveOpen = (open: boolean, tab: Conditions = {}) => {
	// (Left in a tab other than the one it was last opened in.)
	if (!open && tab.hostID !== allLiveTab.hostID) {
		return;
	}
	allLiveOpen = open;
	allLiveTab = open ? tab : {};
};

// Whether today's page may put a game in its picture without being asked: not
// while this device is in one somewhere else, another tab's page left with its
// game gone. (Left by a page that's gone, or this same one: nobody's.)
export const liveWatchFree = (tab: Conditions = {}) =>
	!activeBroadcast &&
	!ownLiveSimUnderway() &&
	(!isWatchingABroadcast() ||
		(allLiveOpen &&
			(allLiveTab.hostID === tab.hostID || !tabOpen(allLiveTab.hostID))));

// Onto the live game page, in the game this device is following - or into the
// picture on today's page (nothing on the page held for that, only what tells
// of the games live: see liveSpoilerGids). False: the picture it was for is gone, so it isn't
// followed either.
const openFollowedGame = async ({
	gid,
	playByPlay,
	boxScore,
}: NonNullable<typeof followedBroadcastPayload>) => {
	if (!allLiveOpen) {
		followerHold.take();
		await toUI("openWatchedGame", [
			helpers.leagueUrl(["live_game"]),
			{
				gidOneGame: gid,
				playByPlay,
				boxScore,
				fromAction: true,
				mpFollower: true,
			},
		]);
		return true;
	}
	let opened;
	try {
		// (It fetches the game itself: followedLiveGame.)
		opened = await toUI("showWatchedGame", [gid], allLiveTab);
	} catch (error) {
		// (Its tab was closed.)
		ignoreHostClosedError(error);
		setAllLiveOpen(false, allLiveTab);
		opened = false;
	}
	if (opened === false) {
		leaveLiveBroadcast(gid);
		return false;
	}
	return true;
};

// WATCHING A GAME ON THE LEAGUE'S CLOCK. Followed as a league mate's is, but
// what says how far along it is, is the clock: the page is stepped to the
// lines the game has got to (advanceClockWatch), the same on every device
// watching, whenever each came in.
const clockGamePlays = createClockGamePlays({
	transport: () => currentTransport,
	clearsOld: () => !simmedByServer(),
	endsAt: (gid) => liveClockGame(gid)?.endsAt,
	log: syncDebugLog,
});

// This device just simmed these at their tips: their play-by-play, for the
// room.
export const shareClockGames = async (
	games: ({ gid: number } & ClockGamePlays)[],
) => {
	for (const { gid, ...plays } of games) {
		await clockGamePlays.add(gid, plays);
	}
	void clockGamePlays.share();
};

// A game on the league's clock as its page is given it: its plays and its row.
// Undefined: not all of it is here (yet).
export const clockGamePayload = async (gid: number) => {
	const boxScore = await idb.merged.games.get(gid);
	const saved = await idb.merged.liveGamePlayByPlay.get(gid);
	const plays = saved
		? {
				playByPlay: saved.playByPlay as any[],
				frozenRatings: saved.ratings,
			}
		: await clockGamePlays.get(gid);
	return boxScore && plays
		? {
				playByPlay: plays.playByPlay,
				boxScore: plays.frozenRatings
					? { ...boxScore, frozenRatings: plays.frozenRatings }
					: { ...boxScore },
			}
		: undefined;
};

let joiningClockGame: number | undefined;
const watchClockGame = async (
	game: LiveClockGame,
	quiet = false,
): Promise<boolean> => {
	const { gid } = game;
	// (Playing one of its own: going to another would end it for everyone.)
	if (activeBroadcast || ownLiveSimUnderway() || joiningClockGame === gid) {
		return false;
	}
	joiningClockGame = gid;
	const fromAll = allLiveOpen;
	const startedAt = clockStartedAt(game);
	const lid = g.get("lid");
	try {
		if (followedBroadcastPayload?.startedAt !== startedAt) {
			const payload = await clockGamePayload(gid);
			if (
				g.get("lid") !== lid ||
				joiningClockGame !== gid ||
				(fromAll && !allLiveOpen)
			) {
				return false;
			}
			if (!payload) {
				throw new Error("No play-by-play");
			}
			leaveOtherFollow(startedAt);
			followedBroadcastPayload = { startedAt, gid, ...payload };
		}
		// (Again after the wait: its own may have been started meanwhile.)
		if (activeBroadcast || ownLiveSimUnderway()) {
			return false;
		}
		const payload = followedBroadcastPayload;
		const watch = {
			lid,
			game,
			lines: clockGameLines(game, payload.playByPlay),
		};
		roomBroadcastMeta = undefined;
		lastHandledFocus = undefined;
		setWatchablePill(undefined);
		followedBroadcast = {
			startedAt,
			gid,
			expiresAt: game.endsAt,
			heardAt: roomNow(),
			clock: watch,
		};
		if (!(await openFollowedGame(payload))) {
			return false;
		}
		advanceClockWatch();
		recheckLiveSpoilers();
		clockTicker.changed();
		return true;
	} catch (error) {
		syncDebugLog("clock:watch-failed", { gid, error: String(error) });
		if (!quiet) {
			void logEvent({
				type: "error",
				text: "Couldn't load this game. Try again in a moment.",
				saveToDb: false,
			});
		}
		return false;
	} finally {
		if (joiningClockGame === gid) {
			joiningClockGame = undefined;
		}
	}
};

// How long the page has, once the clock has played the game out, to get
// through its last lines before it's left to finish by itself (see
// followedGameGone).
const CLOCK_WATCH_END_MS = 3000;
const clockWatchState = (
	f: { gid: number; startedAt: number },
	game: ClockGame,
	cursor: number,
	now: number,
) => ({
	active: true,
	gid: f.gid,
	isBroadcaster: false,
	startedAt: f.startedAt,
	cursor,
	paused: false,
	gameOver: now >= game.endsAt,
	view: clockGameView(game),
});

const advanceClockWatch = () => {
	const f = followedBroadcast;
	if (!f?.clock) {
		return;
	}
	const now = roomNow();
	const { game, lines } = f.clock;
	if (now >= game.endsAt + CLOCK_WATCH_END_MS) {
		// (Once to leave the page to it, and once it's through.)
		if (!f.ended || f.over || f.left) {
			followedGameGone();
		}
		return;
	}
	const cursor = clockGameCursor(game, lines, now);
	if (f.over || f.left || cursor === f.clock.cursor) {
		return;
	}
	f.clock.cursor = cursor;
	void toUI("updateLocal", [
		{ mpLiveBroadcast: clockWatchState(f, game, cursor, now) },
	]);
};

// Where the one being watched is, for the page to be given along with the game
// itself: told only once it was open, it took it for a game of its own first,
// began building that from the opening tip, and started over.
export const followedClockWatch = () => {
	const f = followedBroadcast;
	if (!f?.clock || f.over || f.left || f.ended) {
		return undefined;
	}
	const now = roomNow();
	const { game, lines } = f.clock;
	return clockWatchState(f, game, clockGameCursor(game, lines, now), now);
};

// THE CLOCK'S TICK (clockLive.ts), room or no room: each live game's score
// and time, the one being watched on to its next lines, and whatever a game
// that has just ended, or just tipped, changes.
let liveOnClock: readonly LiveClockGame[] = [];
// One that was still on when its day ended: a phone message about it may be
// waiting for this (lateNotices.ts).
const lookForLateNotices = () => {
	const was = liveOnClock;
	liveOnClock = liveClockGames();
	const done = g.get("lastDailyCountdownDay");
	if (
		was.some(
			({ gid, day }) =>
				done?.season === g.get("season") &&
				day !== undefined &&
				day <= done.day &&
				!liveOnClock.some((game) => game.gid === gid),
		)
	) {
		getSyncEngine()?.lateNotices.look(true);
	}
};
const closeFinishes = createCloseFinishes({
	room: () => {
		const engine = getSyncEngine();
		return engine?.isCaughtUp() ? engine : undefined;
	},
	log: syncDebugLog,
});
const clockTicker = createClockTicker({
	live: () => liveClockGames().length > 0 || !!followedBroadcast?.clock,
	watching: () => {
		const f = followedBroadcast;
		return (
			writingClockGames() || (!!f?.clock && !f.over && !f.left && !f.ended)
		);
	},
	onTick: () => {
		// (Not from a league half written: the next tick.)
		if (!local.leagueLoaded || writingClockGames()) {
			return;
		}
		advanceClockWatch();
		recheckLiveSpoilers();
		clockGamePlays.tick();
		closeFinishes.tick();
		lookForLateNotices();
	},
});
setClockGamesListener(clockTicker.changed);

// Watch a league mate's live game from where it is now: the one asked about
// or walked out of (no gid), or any of them - the header's live scores, Watch
// live on a schedule. Another one this device is in is walked out of first.
// (`quiet`: not asked for by anyone, so nothing said if it can't be.)
export const watchLiveBroadcast = async (
	gid?: number,
	quiet = false,
): Promise<boolean> => {
	const transport = currentTransport;
	const onClock = gid === undefined ? undefined : liveClockGame(gid);
	if (onClock) {
		return watchClockGame(onClock, quiet);
	}
	const meta = gid === undefined ? roomBroadcastMeta : roomLiveGames.get(gid);
	if (!transport || !meta || !meta.active || meta.expiresAt < roomNow()) {
		return false;
	}
	// Playing a game live here: going to another one would walk out of it, and
	// that is its final for everyone.
	if (activeBroadcast !== undefined) {
		return false;
	}

	const f = followedBroadcast;
	if (f && f.startedAt === meta.startedAt && f.offered) {
		// (Tapped from the header while still being asked about it.)
		withdrawOffer();
	} else {
		leaveOtherFollow(meta.startedAt);
	}
	roomBroadcastMeta = meta;
	lastHandledFocus = meta;

	setWatchablePill(undefined);

	if (
		followedBroadcast?.startedAt === meta.startedAt &&
		followedBroadcastPayload?.startedAt === meta.startedAt
	) {
		followedBroadcast.over = false;
		followedBroadcast.left = false;
		// Back under the spoiler hold, exactly as a fresh join sets it: the rest
		// of the game has not happened yet as far as this screen is concerned.
		if (!(await openFollowedGame(followedBroadcastPayload))) {
			return false;
		}
		pushFollowerState(meta);
		return true;
	}

	// Somebody deliberately asked for this one, so it gets a clean slate rather
	// than whatever the automatic attempts left behind.
	joinFailures.delete(meta.startedAt);
	return followBroadcast(meta, transport);
};

// A crashed broadcaster stops heartbeating but never writes active:false, and
// onSnapshot won't fire again, so the follower must time the lease out itself.
// Called from the health tick.
const checkLiveBroadcastLease = () => {
	// A crashed opt-in broadcaster leaves the pill up with nothing behind it.
	if (roomBroadcastMeta && roomNow() > roomBroadcastMeta.expiresAt) {
		roomBroadcastMeta = undefined;
		setWatchablePill(undefined);
	}
	// (A watch or offer that outlived its broadcast has its own cap.)
	if (
		followedBroadcast &&
		!followedBroadcast.ended &&
		followIsOver(followedBroadcast)
	) {
		syncDebugLog("live:follow-lease-over", {
			gid: followedBroadcast.gid,
			quietMs: roomNow() - followedBroadcast.heardAt,
		});
		withdrawOffer();
		followedBroadcast = undefined;
		followedBroadcastPayload = undefined;
		releaseFollowerHold("lease-expired");
	}
};

// THE FLAG LEFT UP WITH NOTHING BEHIND IT. "Live game in progress" freezes the
// score bar, the ticker and the header, and holds back every repaint a sync
// brings - so a flag nothing owns any more is a screen that never moves again.
// A catch-up with a league-mate's live sim landing in the middle of it left
// exactly that: the data all in, the header still saying a game was on.
// Whatever holds the flag always has a reason this can see - a live sim of
// this device's own, a broadcast being watched or asked about, a league-mate's
// result waiting on its broadcast - so with none of them for a while, the flag
// comes down and everything held back paints. Called from the health tick.
const STRANDED_FLAG_MS = 10_000;
// A broadcast gone while this screen was still in it: the page goes straight
// on to the final, so one still not over well after has nothing left showing
// it (the page never opened - a catch-up was running, say).
const ENDED_WATCH_GRACE_MS = 2 * 60 * 1000;
let strandedSince: number | undefined;
const checkStrandedLiveFlag = () => {
	liveResultWait.dropUnwatchable();
	const f = followedBroadcast;
	if (
		f &&
		f.ended &&
		!f.over &&
		!f.offered &&
		f.endedAt !== undefined &&
		Date.now() - Math.max(f.endedAt, f.aliveAt ?? 0) > ENDED_WATCH_GRACE_MS
	) {
		clearTimeout(endedWatchTimer);
		f.over = true;
		settleAwaitedLiveResult(f.gid);
		releaseFollowerHold("watch-outlived-broadcast");
	}
	const owned =
		ownLiveSimUnderway() ||
		liveResultWait.pending() ||
		(followedBroadcast !== undefined &&
			!followedBroadcast.over &&
			!followedBroadcast.left);
	if (owned) {
		strandedSince = undefined;
		return;
	}
	// (Nothing live, so anything a sync held back may paint.)
	flushDeferredRefreshAfterLive();
	if (!liveFlagShown()) {
		strandedSince = undefined;
		return;
	}
	strandedSince ??= Date.now();
	if (Date.now() - strandedSince < STRANDED_FLAG_MS) {
		return;
	}
	strandedSince = undefined;
	syncDebugLog("live:flag-stranded", { held: followerHold.isHeld() });
	if (followerHold.isHeld()) {
		releaseFollowerHold("stranded");
	} else {
		void toUI("updateLocal", [{ liveGameInProgress: false }]);
		flushDeferredRefreshAfterLive();
	}
};

// ---------------------------------------------------------------------------
// Live lottery reveal. Whoever runs the draft lottery heartbeats how many
// picks they've revealed; every other device navigates to the lottery page and
// replays the reveal in lockstep. The result data arrives via the normal
// change log - this only carries the reveal position.
// ---------------------------------------------------------------------------

let lotteryRevealUnsub: (() => void) | undefined;
// The next look at one the league's server draws by the clock.
let nextLotteryPick: ReturnType<typeof setTimeout> | undefined;

// The reveal this device is currently FOLLOWING (not its own), so a new
// broadcast navigates exactly once and expiry can release it.
let followedLotteryReveal: { startedAt: number; expiresAt: number } | undefined;

// Publish this device's reveal state (it just ran the lottery / revealed
// another pick). Called from the UI via the worker API. Best-effort.
export const publishLotteryRevealState = async (update: {
	active: boolean;
	season?: number;
	revealed?: number;
	startedAt?: number;
}) => {
	// The reveal just finished (host reached the last pick, or left the page):
	// release the lottery push we held back so it wouldn't spoil the still-
	// animating reveal. The result itself already synced via the change log, so
	// this only fans out the (now safe) "#1 pick" notification.
	if (update.active === false) {
		const held = endLotteryReveal();
		const releaseEngine = getSyncEngine();
		if (releaseEngine) {
			for (const notification of held) {
				void releaseEngine.publishNotification(notification).catch((error) => {
					console.error(
						"[sync] Failed to publish held lottery notification",
						error,
					);
				});
			}
		}
	}

	const transport = currentTransport;
	const engine = getSyncEngine();
	if (!transport?.publishLotteryReveal || !engine) {
		return;
	}
	try {
		await transport.publishLotteryReveal({
			...update,
			byName: engine.localName,
			expiresAt: roomNow() + LOTTERY_REVEAL_LEASE_MS,
		});
	} catch (error) {
		console.error("publishLotteryRevealState failed", error);
	}
};

// How long a reveal stays live without a heartbeat before viewers treat it as
// over and just show the (already-synced) final result.
const LOTTERY_REVEAL_LEASE_MS = 45_000;

const handleLotteryRevealMeta = (
	meta: import("./types.ts").LotteryRevealMeta | undefined,
	clientId: string,
) => {
	clearTimeout(nextLotteryPick);
	// Our own reveal is driven locally; ignore the echo.
	if (meta && meta.holderId === clientId) {
		return;
	}

	const now = roomNow();
	if (!meta || !meta.active || meta.expiresAt < now) {
		if (followedLotteryReveal) {
			followedLotteryReveal = undefined;
			void toUI("updateLocal", [{ mpLotteryReveal: undefined }]);
		}
		return;
	}

	// A new reveal: navigate this device to the lottery page so everyone
	// watches the picks flip together.
	if (
		!followedLotteryReveal ||
		followedLotteryReveal.startedAt !== meta.startedAt
	) {
		followedLotteryReveal = {
			startedAt: meta.startedAt,
			expiresAt: meta.expiresAt,
		};
		void toUI("realtimeUpdate", [[], helpers.leagueUrl(["draft_lottery"])]);
	} else {
		followedLotteryReveal.expiresAt = meta.expiresAt;
	}

	void toUI("updateLocal", [
		{
			mpLotteryReveal: {
				season: meta.season,
				revealed: meta.every
					? Math.max(-1, Math.floor((now - meta.startedAt) / meta.every) - 1)
					: meta.revealed,
				byName: meta.byName,
				startedAt: meta.startedAt,
			},
		},
	]);
	if (meta.every) {
		const passed = now - meta.startedAt;
		nextLotteryPick = setTimeout(
			() => handleLotteryRevealMeta(meta, clientId),
			passed < 0 ? -passed : meta.every - (passed % meta.every) + 20,
		);
	}
};

// Time out a reveal whose broadcaster vanished, so viewers fall back to the
// synced final result instead of staring at a frozen board. Health tick.
const checkLotteryRevealLease = () => {
	if (followedLotteryReveal && roomNow() > followedLotteryReveal.expiresAt) {
		followedLotteryReveal = undefined;
		void toUI("updateLocal", [{ mpLotteryReveal: undefined }]);
	}
};

// Set while a productive-page-cap re-drive is already queued, so we don't stack
// multiple immediate re-drives on top of the 15s poll timer.

// Called from the UI (on the simmer's device) whenever its auto-play schedule
// changes, to broadcast it to the room. No-op if not connected.
// Whether it reached the room - the scheduler sends it again if not.
export const publishAutoPlayState = async (
	state: SyncedAutoPlay,
): Promise<boolean> => {
	// (Mid-reconnect there is nobody to send it to: not sent, not "sent".)
	if (!currentTransport?.publishAutoPlay) {
		return false;
	}
	try {
		await currentTransport.publishAutoPlay(state);
		// The league glance shows the countdown and each day's sim time, and
		// this device just changed them.
		scheduleGlance();
		return true;
	} catch (error) {
		// The room takes the schedule from the device in charge of simming alone,
		// and the claim that made it somebody else cleared ours: "off" is there
		// already.
		if (
			!state.enabled &&
			(error as { code?: unknown }).code === "permission-denied" &&
			getSyncEngine()?.isAuthority() === false
		) {
			return true;
		}
		console.error("publishAutoPlayState failed", error);
		return false;
	}
};

export const getSyncRequired = () => syncRequired;

// Called before cloud-tracked worker mutations. This is a worker-side backstop
// for a missed/delayed UI auto-reconnect: if the league metadata says this file
// belongs to a sync room, never let the worker treat it as a local-only league.
export const restoreSyncRequiredFromMeta = async () => {
	if (syncRequired || getSyncEngine() !== undefined) {
		return syncRequired;
	}
	const lid = g.get("lid");
	const session = await loadPersistedSyncSession(
		typeof lid === "number" ? lid : undefined,
	);
	if (!session) {
		return false;
	}
	syncRequired = true;
	currentCode = session.code;
	void toUI("updateLocal", [
		{ mpSyncActive: true, mpSyncReady: false, mpSyncReconnecting: true },
	]);
	return true;
};

// True while we intend to be synced but aren't connected yet (reconnecting or
// offline). The sim authority guard uses this to pause simming; the UI shows it.
export const isReconnecting = () =>
	syncRequired && getSyncEngine() === undefined;

// Called by the UI's auto-reconnect the instant it knows this league should be
// synced - before the async connect finishes - so simming is gated during the
// whole reconnect window, not just once it completes.
export const markSyncRequired = async (sessionFromUI?: {
	code: string;
	isHost?: boolean;
}) => {
	syncRequired = true;
	const trimmedFromUI = sessionFromUI?.code?.trim();
	const lid = g.get("lid");
	const lidNumber = typeof lid === "number" ? lid : undefined;
	if (trimmedFromUI) {
		currentCode = trimmedFromUI;
		// Deliberately NOT persisted to the league meta here: only a VALIDATED
		// connect (connectSharedLeague, after the room-binding check) may record a
		// session on the league. Persisting the UI's stored session blindly let a
		// stale localStorage entry (e.g. from a recycled lid) stamp a brand-new
		// league file as belonging to an old room.
	}
	const session = await loadPersistedSyncSession(lidNumber);
	if (session) {
		currentCode = session.code;
	}
	if (getSyncEngine() === undefined) {
		const league =
			lidNumber === undefined
				? undefined
				: await idb.meta.get("leagues", lidNumber);
		void toUI("updateLocal", [
			{
				mpSyncActive: true,
				mpSyncReady: false,
				mpSyncReconnecting: true,
				mpSyncServer: league?.syncServer === true,
				mpPart: partHere(),
				mpOnlyWatches: onlyWatches(),
			},
		]);
	}
};

const pushReadyToUI = (ready: boolean) => {
	currentCloudReady = ready;
	void toUI("updateLocal", [{ mpSyncReady: ready }]);
};

const refreshReady = async () => {
	const engine = getSyncEngine();
	if (!engine) {
		pushReadyToUI(false);
		return false;
	}

	try {
		await engine.ensureReady();
		const cloudReady = engine.isReady();
		pushReadyToUI(cloudReady);
		return cloudReady;
	} catch {
		pushReadyToUI(false);
		return false;
	}
};

export const checkSyncReady = async () => {
	return refreshReady();
};

export const getSyncStatus = async () => {
	const engine = getSyncEngine();
	const ready = await refreshReady();
	return {
		connected: engine !== undefined,
		reconnecting: isReconnecting(),
		ready,
		code: currentCode,
		// "host" now means "current sim authority", read live from the engine.
		isHost: inChargeHere(),
		hostName: hostName(),
	};
};

// Push the current sim authority state into reactive UI local state so the Play menu,
// draft, and sync page can reflect who's in control without polling.
const pushAuthorityToUI = () => {
	void toUI("updateLocal", [
		{
			mpSyncIsHost: inChargeHere(),
			mpSyncServer: simmedByServer(),
			mpCommissioner: isCommissioner(),
			mpPart: partHere(),
			mpOnlyWatches: onlyWatches(),
			mpSyncHostName: hostName(),
			mpSyncReady: currentCloudReady,
		},
	]);
};

// Sim here on this device (become the one allowed to advance the league).
export const claimSyncAuthority = async () => {
	const engine = getSyncEngine();
	// (A league's own server is in charge for good.)
	if (simmedByServer()) {
		return;
	}
	// Not while the device in charge is in the middle of a step (a sim, a phase
	// change, the smart CPU thinking): its results would land over the new
	// one's, and league mates' held moves would go out into it.
	if (engine?.isRoomBusy()) {
		logEvent({
			type: "error",
			text: `${currentHostName ?? "Someone"} is in the middle of simming. Try again when it's done.`,
			saveToDb: false,
			showNotification: true,
		});
		return;
	}
	await engine?.claimAuthority();
};

// One row in the sync-activity view: a single change (or a whole bulk batch,
// collapsed into one row), with whether THIS device has caught up through it.
export type SyncActivityItem = {
	key: string;
	action: string;
	// The order key: the version number (the chain's position, compared with
	// the watermark below). Not a time.
	ts: number;
	// When it was made (ms), when known - what the page shows as "5m ago".
	at?: number;
	// How many records this change touched (summed across a bulk batch).
	records: number;
	// Did this device produce it?
	mine: boolean;
	// Is it at or below our durable catch-up watermark (i.e. accounted for)?
	caughtUp: boolean;
	// Which gameAttributes keys this change carried (e.g. "phase", "daysLeft"), so
	// the sync log makes it obvious whether a phase change actually shipped.
	attrs: string[];
};

// Read the whole shared change log and report, per change, whether this device
// has applied/caught up through it. Bulk batches (sims) collapse to one row.
export const getSyncActivity = async (): Promise<{
	connected: boolean;
	watermark: number;
	items: SyncActivityItem[];
}> => {
	const engine = getSyncEngine();
	if (!engine) {
		return { connected: false, watermark: 0, items: [] };
	}

	// Only the most recent activity - never read the whole log (which can be huge
	// for a long-running league) just to render this list.
	const entries = await engine.fetchRecentLog(SYNC_ACTIVITY_LIMIT);
	const watermark = engine.getPersistedSeq();
	const clientId = engine.clientId;

	// Collapse chunked bulk batches (which share a batchId) into a single row.
	// gameAttributes keys carried by an entry (phase, daysLeft, etc.). String-part
	// entries aren't independently parseable, so they carry this as metadata.
	const attrsOf = (entry: (typeof entries)[number]): string[] =>
		entry.attrs ??
		entry.changeset.changes
			.filter((c) => c.store === "gameAttributes")
			.map((c) => String(c.id));

	const byKey = new Map<string, SyncActivityItem>();
	for (const entry of entries) {
		const key = entry.batchId ?? entry.id;
		const records = entry.records ?? entry.changeset.changes.length;
		const mine = entry.authorId === clientId;
		const existing = byKey.get(key);
		if (existing) {
			// String-part entries carry the WHOLE batch's record count as metadata
			// (take the max); legacy chunks each carry their own slice (sum them).
			existing.records =
				entry.records !== undefined
					? Math.max(existing.records, records)
					: existing.records + records;
			existing.ts = Math.max(existing.ts, entry.seq);
			if (entry.at !== undefined) {
				existing.at = Math.max(existing.at ?? 0, entry.at);
			}
			existing.caughtUp = mine || existing.ts <= watermark;
			for (const attr of attrsOf(entry)) {
				if (!existing.attrs.includes(attr)) {
					existing.attrs.push(attr);
				}
			}
		} else {
			byKey.set(key, {
				key,
				action: entry.action,
				ts: entry.seq,
				at: entry.at,
				records,
				mine,
				caughtUp: mine || entry.seq <= watermark,
				attrs: attrsOf(entry),
			});
		}
	}

	// Newest first.
	const items = [...byKey.values()].sort((a, b) => b.ts - a.ts);
	return { connected: true, watermark, items };
};

// A one-shot, self-describing snapshot of THIS device's sync state, for pasting
// into a diagnosis. Prepended to the copied debug logs so a capture is useful on
// its own - it identifies whose device it is and whether it's caught up, stuck,
// or has a dead listener - even if the log buffer is thin.
export const getSyncDebugSnapshot = async (): Promise<string> => {
	const engine = getSyncEngine();
	const lines: string[] = [];
	lines.push("=== MP SYNC SNAPSHOT ===");
	// The build the WORKER is running. Compared against the UI's version in the
	// copy header, this exposes a stale worker/service-worker cache instantly —
	// the "your fix isn't actually running on my phone yet" case.
	lines.push(`workerVersion=${env.bbgmVersion}`);
	try {
		lines.push(
			`lid=${g.get("lid")} userTid=${g.get("userTid")} season=${g.get("season")} phase=${g.get("phase")}`,
		);
	} catch {
		// g may be unavailable very early; not worth failing the snapshot.
	}
	lines.push(
		`connected=${engine !== undefined} reconnecting=${isReconnecting()} room=${currentCode ?? "—"} inChargeOfSimming=${engine?.isAuthority() ?? false} simmer=${currentHostName ?? "—"}`,
	);
	if (engine instanceof SyncEngineV2) {
		lines.push(engine.getV2SnapshotLine());
	}
	if (engine) {
		const d = engine.getCatchUpDiagnostics();
		const contactAge = engine.contactAge();
		const lastDelivery = engine.getLastChangesDeliveryAt();
		lines.push(
			`caughtUp=${d.caughtUp} behind=${d.behind} persistedSeq=${d.persistedSeq} maxSeq=${d.maxSeq}`,
		);
		lines.push(
			`liveListener=${d.liveSubscription} lastChangesDeliveryMsAgo=${lastDelivery > 0 ? Date.now() - lastDelivery : "never"} contactAgeMs=${contactAge ?? "—"}`,
		);
		lines.push(
			`catchingUp=${d.catchingUp} pendingBatches=${d.pendingBatches} rebuilding=${d.rebuilding} applyFailed=${d.applyFailed} failedApplies=${d.failedApplies} progress=${d.progressDone}/${d.progressTotal}`,
		);
		if (d.pendingBatches > 0) {
			lines.push(`pendingBatchDetail=${JSON.stringify(d.pendingBatchDetail)}`);
		}
	}
	// Survives a crash, unlike the log below - which is the whole point. A
	// recovery still recorded as in flight means the app died inside it, and
	// names which one.
	try {
		const attempt = await readRecoveryAttempt(g.get("lid"));
		if (attempt) {
			lines.push(
				`unfinishedRecovery=${attempt.op} failures=${attempt.failures} startedMsAgo=${Date.now() - attempt.startedAt}`,
			);
		}
	} catch {
		// Diagnostics must never be the thing that fails.
	}
	// Every phase change this device ran itself, durably - the origin of a
	// phantom advance survives the crash/heal cycle that erases the in-memory
	// log. See phaseForensics.ts for the field incident behind it.
	try {
		lines.push(formatPhaseForensics(await getPhaseForensics()));
	} catch {
		// Diagnostics must never be the thing that fails.
	}
	// Every injury change on this device with its source - the record built
	// after two field incidents where a countdown lost days and the evidence
	// was gone before anyone looked. See injuryForensics.ts.
	try {
		lines.push(formatInjuryForensics(await getInjuryForensics()));
	} catch {
		// Diagnostics must never be the thing that fails.
	}
	lines.push(`at=${new Date().toISOString()}`);
	lines.push("=== LOG ===");
	return lines.join("\n");
};

// May THIS device advance the shared league right now? Connection and sim
// authority are checked elsewhere; this is the health half - the checks that
// were missing when a device whose local state was corrupted (parked at a
// phantom phase boundary by a bad replay) passed every existing guard and
// simmed its corruption straight into the shared log for everyone. A device
// may not advance while it is mid-repair, flagged for repair, or standing
// somewhere other than where the room's stamped position says the league is.
// Used by the worker's timeline-advance guard and as the auto-play
// scheduler's preflight, so an unattended timer can never fire from a state
// a human would look at and say "that's not our league".
// Is the repair flag still describing a real problem?
//
// Two independent checks, and both have to agree that nothing is wrong. The
// watermark says whether this device has read everything the room has
// published; the schedule says whether a day the league already played past is
// still sitting here unplayed, which is what a genuinely dropped changeset
// looks like in the data. A skipped bulk change that mattered shows up in the
// second even when the first looks clean, which is the whole reason the
// stranded-row check exists.
export const getSimSafety = async (): Promise<
	{ safe: true } | { safe: false; reason: string }
> => {
	const engine = getSyncEngine();
	if (!engine) {
		return { safe: true };
	}

	if (engine.isBusyApplying()) {
		return {
			safe: false,
			reason: "Still applying changes from the cloud. Try again in a moment.",
		};
	}

	// A leftover repair flag from the old protocol. Nothing sets it any more and
	// nothing can act on it, so clear it rather than let it block sims forever.
	const lid = g.get("lid");
	if (await loadResyncNeeded(lid)) {
		await saveResyncNeeded(lid, false);
		syncDebugLog("connect:cleared-legacy-resync-flag", { lid });
	}

	// A game the league has played that is still to be played here: got from the
	// room first, as this sim would play it a second time (missedGames.ts).
	if (!(await missedGamesSettled())) {
		return {
			safe: false,
			reason:
				"This device is still getting a result it missed. Try again in a moment.",
		};
	}

	// A device whose league fails the catastrophe check (stripped rosters, no
	// teams) must not sim: results computed from a broken league are broken
	// results, and once published they become everyone's.
	const integrityProblems = await checkLeagueIntegrity();
	if (integrityProblems.length > 0) {
		return {
			safe: false,
			reason: `This device's copy of the league looks damaged (${integrityProblems[0]}). Ask whoever is in charge of simming for a fresh export and re-import it - simming now would spread the damage.`,
		};
	}

	// No position-stamp comparison. That was the old protocol's second opinion,
	// needed because its watermark could lie about being caught up. A device on
	// the chain that is caught up has PROVEN it - applied version equals the
	// CAS-committed room version - and the guard above this already refused to
	// advance without that. Judging it a second time against a stamp that only
	// moves on advances, and whose day arithmetic disagrees with computed
	// positions in the playoffs, produced false refusals and the "heal" that
	// followed them is what rewound people's leagues.
	return { safe: true };
};

// Force a full catch-up: re-read the log's tail and re-apply it from scratch.
// A day that was simmed here and never reached the room - see
// republishUnsyncedDays.ts for how a league gets into that state. Reported
// first so the size of the repair is visible before anything is published, then
// performed on a second, explicit call.
export const reportUnsyncedDays = async (): Promise<UnsyncedDaysReport> => {
	const engine = getSyncEngine();
	if (!engine) {
		return { kind: "none", reason: "Not connected to a shared league." };
	}
	if (!(engine instanceof SyncEngineV2)) {
		return {
			kind: "none",
			reason: "This repair only applies to v2 rooms.",
		};
	}
	if (!engine.isCaughtUp()) {
		return {
			kind: "none",
			reason:
				"This device is still catching up on the room. Let it finish first - what looks like a missing day may just be one that has not arrived yet.",
		};
	}
	return describeUnsyncedDays(engine.getAuthority(), engine.isAuthority());
};

export const pushUnsyncedDays = async (): Promise<{
	published: boolean;
	report: UnsyncedDaysReport;
	outcome?: "confirmed" | "queued";
}> => {
	const engine = getSyncEngine();
	if (!engine || !(engine instanceof SyncEngineV2)) {
		return {
			published: false,
			report: { kind: "none", reason: "Not connected to a v2 shared league." },
		};
	}
	if (!engine.isCaughtUp()) {
		return {
			published: false,
			report: {
				kind: "none",
				reason: "Still catching up on the room; not publishing anything yet.",
			},
		};
	}

	// Let any drain in flight finish, so this is not racing the very mechanism
	// it exists to compensate for.
	await engine.waitUntilIdle(30_000);

	const { changeset, report } = await buildUnsyncedDaysChangeset(
		engine.getAuthority(),
		engine.isAuthority(),
	);
	if (report.kind !== "found" || changeset.changes.length === 0) {
		return { published: false, report };
	}

	syncDebugLog("v2:pushing-unsynced-days", {
		season: report.season,
		days: report.days,
		games: report.games,
		records: report.records,
	});

	// Published under a label that is NOT a timeline advance, on purpose. These
	// records are already final - they describe games that have been played - so
	// if the room moves under this publish the right answer is to retry on top of
	// wherever it got to, which is what an edit does. An advance would be
	// discarded, which is the behaviour that lost the day in the first place.
	const outcome = await engine.onLocalChangeset(
		changeset,
		"main.pushUnsyncedDays",
		[],
	);
	syncDebugLog("v2:pushed-unsynced-days", { outcome, records: report.records });
	return { published: true, report, outcome };
};

export const resyncSharedLeague = async (): Promise<{
	total: number;
	applied: number;
	incomplete: number;
	failed: boolean;
}> => {
	const engine = getSyncEngine();
	if (!engine) {
		throw new Error("Not connected to a sync room.");
	}
	// Give an in-flight drain a moment to wind down rather than shouldering it
	// aside; past that, the person clicked the button for a reason.
	await engine.waitUntilIdle(30_000);

	// V2 has its own checkpoint, and must never come near the code below: that
	// path reads the V1 snapshot docs, which a v2 room never writes. In a room
	// that has only ever been v2 the read finds nothing and the whole button
	// degrades to an ordinary catch-up - a no-op exactly when the version
	// counter agrees with the room and the DATABASE is what's wrong, which is
	// the only reason anyone presses this. In a room upgraded from v1 it is
	// worse: the stale v1 snapshot restores over the league while
	// syncV2AppliedVersion stays at the head, so the device is rolled back and
	// then believes it is caught up.
	if (engine instanceof SyncEngineV2) {
		return engine.forceCheckpointRestore();
	}

	// THERE IS NO SAFE WAY TO REBUILD A DIVERGED v1 DEVICE FROM HERE, so this
	// no longer pretends there is.
	//
	// It used to try two things. The room's snapshot - but nothing publishes
	// those any more, so any that survive are frozen at the date they were
	// written and restoring one is a time machine, not a repair. Then, failing
	// that, a windowed replay: re-reading ten thousand old changesets and
	// applying them over the live database. That is the one this file has
	// warned about in capitals for months - "re-applying old history over a
	// live database is not recovery, it is the wipe" - and it is what sent a
	// league-mate's file back to the start of the season after a toast in this
	// same build told him to press this button.
	//
	// A device whose data has genuinely diverged needs a fresh export from
	// someone who is correct. Saying so is not a worse answer than a replay; it
	// is the same answer without destroying the league on the way to it.
	throw new Error(
		"This device can't be repaired from the cloud. Ask whoever is in charge of simming for a fresh export of the league, then import it and rejoin the room.",
	);
};

// Join a shared-league sync room. All devices using the same `code` see each
// other's changes. Everyone should already be on the same league file - on
// connect we catch up on everything that happened since we were last synced,
// then stay live.
// `explicit` marks a join the user asked for by name (typing the code on the
// sync page, or choosing a room at league creation). Only an explicit join may
// BIND a league file to a room; automatic reconnects merely resume a binding
// that already exists.
let connectQueue: Promise<unknown> = Promise.resolve();

// One step of a connect that never answers must not hold the connect - and
// every connect queued behind it - open for the life of the page. Field
// report: a league in a room, opened, showing as one that had never been in
// one until a reload. Timing out fails the connect, and the auto-reconnect
// goes round again.
const CONNECT_STEP_MS = 20_000;
// (The SDK's chunk, the first time round, can be a big download on a phone.)
const CONNECT_LOAD_MS = 60_000;
// The most a connect waits on cycling a quiet channel (see below).
const CONNECT_CYCLE_MS = 5000;
// (A step that took a while is logged with how long, so a capture of a slow
// connect says where the time went.)
const CONNECT_SLOW_STEP_MS = 1500;
const connectStep = <T>(
	promise: Promise<T>,
	what: string,
	ms = CONNECT_STEP_MS,
): Promise<T> =>
	new Promise((resolve, reject) => {
		const startedAt = Date.now();
		const timer = setTimeout(() => {
			syncDebugLog("connect:step-timeout", { what, ms });
			reject(new Error(`Timed out connecting (${what})`));
		}, ms);
		promise.then(
			(value) => {
				clearTimeout(timer);
				const took = Date.now() - startedAt;
				if (took >= CONNECT_SLOW_STEP_MS) {
					syncDebugLog("connect:step-slow", { what, ms: took });
				}
				resolve(value);
			},
			(error) => {
				clearTimeout(timer);
				reject(error);
			},
		);
	});

export const connectSharedLeague = async (options: {
	code: string;
	isHost?: boolean;
	explicit?: boolean;
	// A bring-your-own-Firestore project for this room. Omitted for ordinary
	// rooms, which use the built-in default project.
	firebaseConfig?: FirebaseConfig;
	// What it may ask of a league's own server.
	keys?: ServerKeys;
	// It is getting one (serverStart.ts).
	server?: OwnServer;
}) => {
	// Serialize connects. Two connects racing (e.g. the UI auto-reconnect and an
	// explicit join firing together) each tore down the other's half-built
	// session and left TWO live engines draining the same log concurrently -
	// interleaved catch-up passes with different watermarks churning forever.
	// The second caller now waits for the first to finish, then (if it's a
	// redundant reconnect to the same room) becomes a no-op inside doConnect.
	const run = connectQueue.then(
		() => doConnectSharedLeague(options),
		() => doConnectSharedLeague(options),
	);
	connectQueue = run.then(
		() => undefined,
		() => undefined,
	);
	return run;
};

// From the moment there is an engine, what changes here is noted, for it to
// publish. (Noting began at the very end of a connect, a good second after the
// engine was there to be found: what somebody did in between was let through,
// done here, and never got to anybody else. Then the noting began afresh.)
const nowConnected = (engine: SyncEngineV2) => {
	changeTracker.reset();
	changeTracker.enable();
	// Arm the invisible-write canary: any write outside a capture/apply window
	// while synced is a silent room fork in the making - report it loudly.
	changeTracker.setCanary(true);
	setSyncEngine(engine);
};

const doConnectSharedLeague = async ({
	code,
	isHost = false,
	explicit = false,
	firebaseConfig,
	keys = {},
	server,
}: Parameters<typeof connectSharedLeague>[0]) => {
	const trimmed = code.trim();
	if (!trimmed) {
		throw new Error("A league code is required.");
	}

	// A copy of the game that another copy on this device took over from stays
	// off until it is reloaded - reconnecting would take syncing back from the
	// copy that has the league as it is (see instanceOwner.ts).
	if (hasStoodDown()) {
		syncDebugLog("connect:stood-down", { code: trimmed });
		return { connected: false };
	}

	// Never connect while the league itself is still loading (or an import is
	// mid-flight). The UI's auto-reconnect fires as soon as it sees a lid, which
	// on a SharedWorker (desktop) races the worker's own league switch: the
	// connect flow then reads `g` inside the reset window ("Attempt to get
	// g.userTid while it is not already set") or opens a transaction on the
	// league DB while beforeLeague is closing the previous handle ("The database
	// connection is closing"). Wait for the load to finish; if it doesn't within
	// the deadline, report not-connected - the auto-reconnect retries with
	// backoff, and the sim gate (markSyncRequired) is already holding sims.
	{
		const deadline = Date.now() + 30_000;
		while (!local.leagueLoaded && Date.now() < deadline) {
			await new Promise((resolve) => {
				setTimeout(resolve, 250);
			});
		}
		if (!local.leagueLoaded) {
			syncDebugLog("connect:league-not-loaded", { code: trimmed });
			return { connected: false };
		}
	}

	// An automatic reconnect that finds a live session for this exact room and
	// league is redundant - reconnecting anyway would tear down a healthy engine
	// and replay its catch-up. Only an EXPLICIT join (the user typed/chose the
	// code) forces a fresh connect.
	{
		const existing = getSyncEngine();
		const lidNow = g.get("lid");
		if (
			// (Nor under a sim going on here, which writes for this one.)
			(!explicit || changeTracker.midway()) &&
			existing !== undefined &&
			currentCode === trimmed &&
			connectedLid !== undefined &&
			connectedLid === (typeof lidNow === "number" ? lidNow : undefined)
		) {
			syncDebugLog("connect:duplicate-skipped", {
				code: trimmed,
				lid: connectedLid,
			});
			syncRequired = true;
			setServerKeys(keys);
			void leagueServerChanged();
			pushSyncStateFull();
			return {
				connected: true,
				code: trimmed,
				isHost,
				clientId: existing.clientId,
			};
		}
	}

	// A league-mate's game being watched here survives a reconnect to the same
	// room: the broadcast is still the room's, and its heartbeats pick up where
	// they left off. Dropping it on every session cycle threw the page to the
	// final and put the score in the bar, mid-game.
	const lidAtConnect = g.get("lid");
	// (One on the league's clock is the league's, connected or not.)
	const keepFollow =
		followedBroadcast !== undefined &&
		!followedBroadcast.over &&
		(followedBroadcast.clock
			? followedBroadcast.clock.lid === lidAtConnect
			: currentCode === trimmed &&
				connectedLid !== undefined &&
				connectedLid ===
					(typeof lidAtConnect === "number" ? lidAtConnect : undefined));

	// And so does this device's own game being broadcast: a dropped connection
	// part way through it used to end the broadcast with the clear going out
	// on the dead connection, leaving the game Delayed on every other device
	// while its page played on to the final, heard by nobody.
	// (By the room it started in: a try that failed in between has already
	// forgotten which room this device was in.)
	const keepBroadcast =
		activeBroadcast !== undefined &&
		activeBroadcast.code === trimmed &&
		activeBroadcast.lid !== undefined &&
		activeBroadcast.lid ===
			(typeof lidAtConnect === "number" ? lidAtConnect : undefined);

	// Tear down any existing live session first, but do not erase the persisted
	// room intent while reconnecting/switching transports.
	await teardownSharedLeague({
		clearPersisted: false,
		reconnecting: true,
		keepFollow,
		keepBroadcast,
	});

	const hadServer =
		(await idb.meta.get("leagues", lidAtConnect!))?.syncServer === true;
	const simmedElsewhere = hadServer || server !== undefined;

	// From here on this device is committed to the session, so simming stays
	// gated through the whole async connect (and if it throws) - never sim
	// offline and diverge.
	syncRequired = true;

	// The teardown just told the screen this league is not in a room. It is,
	// and is on its way back: say so through the whole reconnect, not only once
	// it is through - otherwise every reconnect read "Not connected" while it
	// ran, and one that never got through read that way for good.
	if (!explicit) {
		void toUI("updateLocal", [
			{
				mpSyncActive: true,
				mpSyncReady: false,
				mpSyncReconnecting: true,
				mpSyncServer: simmedElsewhere,
			},
		]);
	}

	// Point Firebase at this room's project - a bring-your-own-Firestore project
	// when the caller supplied one, or the built-in default otherwise - BEFORE
	// the first Firebase touch (auth) below. With no custom config this resets to
	// the default project, so an ordinary room is unaffected.
	setActiveFirebaseConfig(firebaseConfig);

	// First touch of the Firebase SDK in this session, and the point its chunk is
	// fetched. Everything above here runs in a league that never connects, which
	// is why the import is deferred to exactly this line.
	const backend = await connectStep(
		loadSyncBackend(),
		"sync-backend",
		CONNECT_LOAD_MS,
	);

	// Authenticate - the uid is our stable, rule-enforceable sync identity.
	const clientId = await connectStep(backend.ensureAnonymousAuth(), "auth");

	const lid = g.get("lid");
	const lidNumber = typeof lid === "number" ? lid : undefined;
	connectedLid = lidNumber;
	const watermark = await loadWatermark(lid);

	// The position this connect will start catching up FROM. If the file was a
	// fresh, up-to-date export of this room, the import should have stamped a
	// near-head watermark here; a 0 means the checkpoint wasn't applied and this
	// device will replay the entire room history (see import:checkpoint).
	syncDebugLog("connect:initial-watermark", {
		lid: lidNumber,
		watermark,
		explicit,
	});

	const transport = new backend.FirebaseTransport(trimmed, clientId, {
		sinceTs: watermark,
	});
	// The connect's reads on the SDK's channel go round it when it goes quiet
	// (see connectRescue.ts) - and any of them still out once they have all
	// been answered says the channel itself is stuck (see below).
	const channel = stallTracker();

	// THERE IS ONE PROTOCOL. Every room runs the version chain: a single integer
	// in the cloud, every change claims N+1 by compare-and-set, every device
	// remembers the last version it applied and asks for the ones after it. No
	// watermarks, no reassembly, no position stamps, no repair passes.
	//
	// The old protocol tried to understand the whole league - comparing where
	// each device thought it was, hunting for damage, restoring whole-file
	// snapshots over live data. Every league-wrecking incident came from that
	// machinery, so it is gone rather than merely discouraged.
	//
	// allowCache: detection tolerates a briefly-unreachable server (a stale
	// answer and no answer are equally harmless - a room's protocol never
	// changes).
	//
	// A read that FAILED is not "no pointer yet", though: that path ends in
	// tearing the session down (the room taken for one on the old protocol, or
	// one that couldn't be set up), which on a reconnect dropped the league out
	// of its room - sims ungated, the page "Not connected" - over one slow read
	// at startup. Only a deliberate join gives up on it; a reconnect keeps the
	// league in its room and goes round again.
	let v2State;
	try {
		v2State = await connectStep(
			withRescue(
				transport.fetchRoomV2State({ allowCache: true }),
				(signal) => transport.fetchRoomV2StateDirect(signal),
				"room-state",
				channel.stalled,
			),
			"room-state",
		);
	} catch (error) {
		syncDebugLog("connect:room-state-failed", { error: String(error) });
		if (explicit) {
			await teardownSharedLeague({ clearPersisted: false, keepBroadcast });
			void toUI("updateLocal", [{ mpSyncActive: false }]);
		}
		throw new Error(
			"Couldn't reach the room. Check your connection and try again.",
		);
	}
	if (v2State === undefined) {
		// No pointer yet. Either a brand-new room, which gets one, or a room from
		// before the chain existed, which cannot be converted in place: its
		// history is in a format nothing reads any more, and pretending otherwise
		// would silently start everyone from a blank slate.
		//
		// Unknown counts as "has history". A failed read must never be the reason
		// a v2 pointer gets minted into a room that already holds v1 entries.
		const legacyEntries = await transport
			.countEntriesSince(0)
			.catch(() => undefined);
		if (legacyEntries === 0 && !explicit && hadServer) {
			await leagueEnded(trimmed);
			throw new Error(ERROR_MESSAGE_SYNC_ROOM_MISMATCH);
		}
		if (legacyEntries === undefined || legacyEntries > 0) {
			await teardownSharedLeague({ clearPersisted: false, keepBroadcast });
			void toUI("updateLocal", [{ mpSyncActive: false }]);
			throw new Error(
				"This room uses the old sync protocol, which has been removed. Create a new room, then have everyone import the same league export and join it.",
			);
		}
		const initialized = await transport
			.commitV2Version(
				{
					version: 0,
					authorId: clientId,
					byName: "Host",
					at: Date.now(),
					action: "init",
				},
				0,
			)
			.catch(() => false);
		if (initialized) {
			v2State = await transport.fetchRoomV2State().catch(() => undefined);
			syncDebugLog("connect:v2-room-initialized", { code: trimmed });
		}
	}
	if (v2State === undefined) {
		await teardownSharedLeague({ clearPersisted: false, keepBroadcast });
		void toUI("updateLocal", [{ mpSyncActive: false }]);
		throw new Error(
			"Couldn't set up this room. Check your connection and try again.",
		);
	}

	// Room <-> league binding, both protocols, checked BEFORE anything can
	// move in either direction. A room is claimed by exactly one league
	// lineage, permanently; a league carries its identity in gameAttributes
	// (so it travels inside every checkpoint and export). A league that
	// arrives at a room claimed by a DIFFERENT lineage is refused at the door
	// - the failure mode this kills is the one that corrupted a main save
	// twice: wrong-league data reaching a league DB through a room, whether
	// via a zombie engine, a second tab, an old build, or a reused room code
	// still holding another league's state.
	// The discriminator is EXPLICIT vs AUTOMATIC, exactly as the older
	// room-fingerprint check above uses it, because that is what actually
	// separates the two situations:
	//
	//   - Typing a room code and pressing Connect IS the statement "this
	//     league belongs in this room". A league-mate joining with a copy that
	//     minted its own identity (or an older copy, or a re-created room) must
	//     always be able to do this, or the protection locks legitimate players
	//     out of their own league with no way back. It adopts the room's
	//     identity.
	//   - An AUTOMATIC reconnect carries no such intent, so a mismatch there is
	//     reported loudly - but it does NOT block the connect. See the comment
	//     on the "refused" branch below for why that check had to give way.
	{
		const outcome = await resolveLeagueIdentity({
			localId: await readLocalLeagueId().catch(() => undefined),
			explicit,
			fetchRoomLeagueId: () =>
				withRescue(
					transport.fetchRoomLeagueId(),
					(signal) => transport.fetchRoomLeagueIdDirect(signal),
					"league-id",
					channel.stalled,
				),
			// (A binding already there is what the claim returns, so the rescue
			// may answer for it; one not there yet leaves it to the claim.)
			claimRoomLeagueId: (id) =>
				withRescue(
					transport.claimRoomLeagueId(id),
					(signal) => transport.fetchRoomLeagueIdDirect(signal),
					"league-claim",
					channel.stalled,
				),
		});
		if (outcome.action === "unverified") {
			// Could not reach the binding doc. Connecting anyway is safe: the
			// payload provenance check still refuses a wrong-league restore, and
			// blocking here would strand a device on a flaky network with a
			// spinner it can never get past.
			syncDebugLog("connect:league-identity-unverified", {
				code: trimmed,
				error: outcome.error,
			});
		} else if (outcome.action === "refused") {
			// ADVISORY, NOT BLOCKING - a deliberate retreat.
			//
			// Identities are minted per league COPY, so two devices holding the
			// SAME league can hold different ones: whichever claimed the room
			// first wins, and every other device mismatches forever. Refusing on
			// that stopped automatic reconnects working on every device but one -
			// a constant, certain harm - in exchange for a check that cannot
			// distinguish "same league, minted separately" from "different
			// league". Only manual Connect got through, because that rebinds.
			//
			// The check that CAN tell them apart is the payload provenance test
			// at restore time: it compares the identity carried inside the data
			// against this league's own and refuses a wrong-league restore with
			// nothing touched. That is where the damage would actually happen,
			// and it does not depend on this one.
			//
			// So: adopt the room's identity, connect, and say so. Once every
			// device has converged on the room's identity - which now happens by
			// itself, since a device without one adopts - a mismatch will mean
			// something again.
			syncDebugLog("connect:league-identity-adopted-on-mismatch", {
				code: trimmed,
				local: outcome.local,
				room: outcome.room,
			});
			if (!explicit) {
				logEvent({
					type: "error",
					text: `This league and room ${trimmed} were carrying different sync ids, so this device adopted the room's. If you did not expect this league to be in room ${trimmed}, disconnect before simming.`,
					saveToDb: false,
					persistent: true,
				});
			}
			try {
				await writeLocalLeagueId(outcome.room);
			} catch (error) {
				syncDebugLog("connect:league-identity-write-failed", {
					error: String(error),
				});
			}
		} else if (outcome.action !== "matched") {
			// Writing the identity is local-only, and failing to record it must
			// not block the connect either - the next connect re-derives it.
			try {
				await writeLocalLeagueId(outcome.id);
			} catch (error) {
				syncDebugLog("connect:league-identity-write-failed", {
					error: String(error),
				});
			}
			syncDebugLog(
				outcome.action === "rebound"
					? "connect:league-identity-rebound"
					: "connect:league-identity-bound",
				{ code: trimmed, action: outcome.action },
			);
		}
	}

	// Marker <-> room binding. A v2 applied-version marker is meaningful only
	// within ONE room's chain, but it lives in the league DB - so a COPY of a
	// league that synced in some other room arrives carrying that room's
	// number, and every downstream decision (caught-up, publish target,
	// checkpoint freshness) would believe it. That is how two rooms sharing a
	// league lineage cross-contaminated: copies pass the room fingerprint
	// check by design (all members import the same file), so the fingerprint
	// cannot catch this. If this league copy is not bound to THIS room, zero
	// the marker: it joins cleanly through the room's checkpoint, exactly like
	// a fresh device.
	try {
		const roomRow = await (idb.league as any).get(
			"gameAttributes",
			"syncV2Room",
		);
		const boundRoom =
			typeof roomRow?.value === "string" ? roomRow.value : undefined;
		if (boundRoom !== trimmed) {
			const transaction = (idb.league as any).transaction(
				"gameAttributes",
				"readwrite",
			);
			transaction.objectStore("gameAttributes").put({
				key: "syncV2AppliedVersion",
				value: 0,
			});
			transaction.objectStore("gameAttributes").put({
				key: "syncV2Room",
				value: trimmed,
			});
			transaction.objectStore("gameAttributes").delete("syncV2ReplayThrough");
			transaction.objectStore("gameAttributes").delete("syncV2MissedLooked");
			await transaction.done;
			// (Nor was anything waiting to go up made in this copy of it.)
			await outbox.clear(trimmed);
			syncDebugLog("connect:v2-room-binding-reset", {
				previous: boundRoom,
				code: trimmed,
			});
		}
	} catch (error) {
		// Refuse to connect rather than run on an unverified marker.
		throw new Error(
			`Could not verify this league's sync state: ${String(error)}`,
		);
	}

	// Retention gap check. Catch-up is a `ts >` range read, so a device whose
	// watermark predates everything left in the log finds nothing missing and
	// would declare itself current while holding stale records - silently, which
	// is the worst way for this system to fail. Compare against the oldest entry
	// that actually survives and refuse to connect rather than diverge.
	//
	// Only reachable once the log is being trimmed AND this device has been away
	// longer than the retention window; a device inside the window sees its own
	// already-applied entries as the oldest and passes.
	// Room ↔ league-file binding check. Each room carries a fingerprint
	// (leagueId) of the league file it belongs to, and each synced league stores
	// the same fingerprint in its meta row. Without this, any stale session
	// pointer could silently connect the WRONG file to a room and cross-pollute
	// both. Rules:
	//   - Fingerprints on both sides must match, always.
	//   - An unbound league may bind to a room only on an EXPLICIT join (the
	//     user typed/chose the code), or - legacy grandfather - when this league's
	//     meta already carries a validated session for this exact room.
	//   - Binding is recorded after connect succeeds (meta + room registry).
	const metaLeagueId = await loadSyncLeagueId(lidNumber);
	const priorSession = await loadPersistedSyncSession(lidNumber);
	const roomLeagueId = (
		await connectStep(
			withRescue(
				transport.getRoomInfo(),
				(signal) => transport.getRoomInfoDirect(signal),
				"room-info",
				channel.stalled,
			),
			"room-info",
		)
	)?.leagueId;
	const refuse = async () => {
		// Only scrub the persisted session if it pointed at the room being
		// refused - a failed explicit join to some OTHER room must not erase the
		// league's valid session.
		if (priorSession?.code === trimmed) {
			await clearPersistedSyncSession(lidNumber);
		}
		syncRequired = false;
		currentCode = undefined;
		connectedLid = undefined;
		void toUI("updateLocal", [
			{ mpSyncActive: false, mpSyncReady: false, mpSyncReconnecting: false },
		]);
		throw new Error(ERROR_MESSAGE_SYNC_ROOM_MISMATCH);
	};
	if (
		metaLeagueId !== undefined &&
		roomLeagueId !== undefined &&
		metaLeagueId !== roomLeagueId
	) {
		await refuse();
	}
	if (
		metaLeagueId === undefined &&
		!explicit &&
		priorSession?.code !== trimmed
	) {
		await refuse();
	}
	const boundLeagueId = metaLeagueId ?? roomLeagueId ?? makeLeagueId();

	// A read the rescue had to answer for that the channel is STILL sitting on
	// is a channel gone quiet, not a slow one. Cycle it once now, before the
	// engine puts its listeners and its catch-up on it, rather than leave the
	// walk to find out read by read - the remedy the engine itself applies
	// to a quiet channel (see maybeCycleNetwork). Bounded: a cycle that hangs
	// must not hold up the connect.
	if (channel.stillOut()) {
		syncDebugLog("connect:network-cycled", {});
		await Promise.race([
			transport.cycleNetwork().catch(() => {}),
			new Promise((resolve) => setTimeout(resolve, CONNECT_CYCLE_MS)),
		]);
	}

	// This copy of the game is now the one on this device that syncs - any
	// older copy still alive stands down the next time it looks (see
	// instanceOwner.ts).
	if (connectedLid !== undefined) {
		await takeSyncOwnership(connectedLid);
		// Held for this run's life: once it is gone, the run that replaces it
		// on this device can take over a step it held (runAlive.ts).
		holdRunLock();
	}
	setStandDownHandler(async () => {
		await teardownSharedLeague({});
	});

	// (Whether this device was the one simming, for the hooks on taking over.)
	let wasSimmingHere = false;
	const engine = new SyncEngineV2(transport, {
		isHost,
		code: trimmed,
		onAuthorityChange: (authority) => {
			const simmingHere = authority?.holderId === clientId;
			if (simmingHere && !wasSimmingHere) {
				runBecameSimmerHooks();
			}
			wasSimmingHere = simmingHere;
			currentHostName = displayHolderName(authority?.holderName);
			pushAuthorityToUI();
			pushEditsPaused();
			void leagueServerChanged();
			void lookForOffers();
			if (authority === undefined && simmedByServer()) {
				void lookIfEnded(engine, transport);
			}
		},
		onReadyChange: (ready) => {
			pushReadyToUI(ready);
		},
		onPendingChange: (count) => {
			pushPendingUploads(count);
		},
		onNotification: beginDiscordPost,
		isLiveInRoom,
		isPlayingLive: inALiveGame,
		onUploadingChange: (progress) => {
			void toUI("updateLocal", [{ mpSyncUpload: progress }]);
		},
		onUploadComplete: () => {
			uploadOkCounter += 1;
			void toUI("updateLocal", [{ mpSyncUploadOk: uploadOkCounter }]);
			// Everything queued is now confirmed in the room - including a single
			// game whose fence completion was waiting on exactly that.
			completeDeferredSimDayFence();
			wakeIfWaiting();
		},
		// (A copy that is no longer the one syncing on this device leaves its
		// queue for the copy that is.)
		beforePublish: async (entry) =>
			(await stillSyncOwner()) ? revalidateQueuedSingleGame(entry) : "wait",
		onSimTakenBack: giveBackSimDaySlices,
		// The header's catching-up indicator. V2 only reports when the
		// device is visibly behind and working on it (a multi-version walk,
		// or fetches failing and retrying) - exactly when a quiet screen
		// would otherwise read as "is this thing broken?".
		onCatchUpProgress: (progress) => {
			syncDebugLog("connect:catchup-indicator", {
				showing: progress !== undefined,
				done: progress?.done,
				total: progress?.total,
			});
			void toUI("updateLocal", [{ mpCatchUp: progress }]);
		},
		// The league glance: written by whoever made the change, kept level by
		// everyone else in case that build can't (glance.ts).
		onRemoteApplied: (changeset) => {
			void lookForOffers();
			if (
				changeset === "checkpoint" ||
				changeset.changes.some((change) => GLANCE_STORES.has(change.store))
			) {
				scheduleGlance("level");
			}
		},
	});
	setupLeagueServer(transport, keys, simmedElsewhere);
	engine.start();
	nowConnected(engine);
	currentCode = trimmed;
	currentHostName = undefined;
	currentCloudReady = false;

	// Hard write-boundary guard: remote changesets may only be applied while the
	// loaded league is still the one this session was opened for. Protects the
	// window where a session outlives a league switch (e.g. mid-import) even if
	// a teardown call is missed.
	setApplyGuard(() => {
		const currentLid = g.get("lid");
		return connectedLid === undefined || currentLid === connectedLid;
	});

	try {
		await engine.ensureReady();
		// Between ready and the claim: the authority doc is the first shared doc
		// that would otherwise be stamped with the placeholder name.
		await refreshSyncLocalName();
		if (isHost) {
			// Only if nobody is in charge of simming - see claimAuthorityIfVacant.
			// isHost is persisted, so claiming outright here meant every reconnect
			// of the room's creator stole simming from whoever was actually using
			// it, and then sat on it.
			await engine.claimAuthorityIfVacant();
		}
	} catch (error) {
		await teardownSharedLeague({ clearPersisted: false, keepBroadcast });
		throw error;
	}

	await savePersistedSyncSession(lid, { code: trimmed, isHost });

	// Record the room ↔ league binding on both sides: the fingerprint in this
	// league's meta row, and (via the registry doc, which also makes the room
	// listable on the admin page) on the room itself. Registry write is
	// best-effort; the meta write is what future reconnect validation reads.
	if (metaLeagueId === undefined) {
		await saveSyncLeagueId(lidNumber, boundLeagueId);
	}
	// (Of a league with a server of its own, that is written once.)
	if (!leagueServer()) {
		void transport.touchRoom?.(boundLeagueId)?.catch(() => {});
	}

	// Finish any upload a previous session left unconfirmed (interrupted mid-send
	// or wedged before a refresh), drop long-dead outbox entries, and surface the
	// initial queued count. Never blocks the connect.
	void engine.drainOutbox();
	void engine.pendingUploadCount().then(pushPendingUploads, () => {});
	void outbox.prune(UNSENT_KEPT_MS);

	// Self-heal a device that silently skipped a bulk change in a prior session
	// (a chunked batch abandoned with its chunks missing, banking the watermark
	// past it - the failure that stranded two follower devices on the old phase
	// after a ready-up advance). The gap is durable (syncResyncNeeded), so a
	// normal catch-up won't re-fetch below the watermark; a full-log resync
	// (idempotent, safe anytime - same as the manual "Force full resync") re-reads
	// and re-applies the whole log in order to land on the room's real state.
	// Clear the marker only after a resync that actually read the log AND applied
	// it cleanly, so an offline/empty read or a still-missing chunk retries on the
	// next connect instead of clearing the flag and staying stuck. Never blocks
	// the connect.
	// Played-game invariant sweep (v1-log fallout only): drop any schedule row
	// whose game already
	// exists (a phantom "upcoming" copy of a played game, left by a partially
	// applied or abandoned changeset in some prior session). Runs once per
	// connect regardless of whether anything new syncs in, so a device carrying
	// this corruption heals just by opening the league.
	// Same spirit for finished-season history: recompute playoffRoundsWon from
	// each season's bracket and fix what a past rough recovery left stale (the
	// "??? champion"). Runs once per connect, in the background.
	void (async () => {
		try {
			// (One with a server of its own is the server's to repair.)
			if (!simmedByServer()) {
				await repairLeagueHistory("connect");
			}
		} catch (error) {
			syncDebugLog("connect:history-repair-failed", { error });
		}
	})();

	// Drive the header connection dot from confirmed live contact, and the
	// "simming…" edits-paused indicator (which also needs a tick to notice a busy
	// lease expiring with no accompanying event).
	lastHealthPushed = undefined;
	lastEditsPausedPushed = undefined;
	pushHealth();
	pushEditsPaused();
	if (healthTimer !== undefined) {
		clearInterval(healthTimer);
	}
	lastMemberTid = undefined;
	lastMemberSid = undefined;
	healthTimer = setInterval(() => {
		// (First: a long gap since the last tick is time spent asleep.)
		wakeClock.tick();
		void roomClockCheck.tick();
		// Still the copy of the game that syncs on this device?
		void stillSyncOwner();
		// Re-assert the whole sync UI state (not just health/edits) so a UI that
		// drifted from the engine - stale "nobody simming", an unlocked Play menu -
		// heals itself within a tick instead of needing a manual refresh.
		pushSyncStateFull();
		// Unlock a follower whose broadcaster went away without a clean end.
		checkLiveBroadcastLease();
		// And never leave the live flag up with nothing live behind it.
		checkStrandedLiveFlag();
		// (A watch ending, a broadcast lapsing: the bars catch up.)
		recheckLiveSpoilers();
		// And a live game somebody's dropped connection left behind is over.
		void sweepLiveGames();
		// Who is watching which live game.
		syncLiveWatching();
		// V2's whole health story: see where the head is (the live listener is
		// the fast path, but this probe is what bounds staleness when a
		// listener dies silently - it asks the cloud once in a while), and
		// keep the room's checkpoint fresh (authority). Both self-throttled
		// and single-flighted. Publishing needs no per-role work here - every
		// device uploads its own changes as versions.
		const engineNow = getSyncEngine();
		if (engineNow instanceof SyncEngineV2) {
			// First, before the probe: if the head has been known-ahead of the
			// applied version for two ticks, say so on screen and make sure a
			// catch-up is actually in flight. This is the only indicator for a
			// silently slow apply (nothing failing, gap too small for the walk
			// to report itself).
			engineNow.reportIfStuckBehind();
			// (A popular league has many who only watch, and each one's read is one
			// its owner may pay for.)
			ticks += 1;
			if (!onlyWatches() || ticks % WATCHERS_PROBE_TICKS === 0) {
				void engineNow.probeHead();
			}
			void engineNow.maybePublishCheckpoint();
			void engineNow.saveTaken().catch(() => {});
			missedGamesTick();
			void engineNow.watchBusyMark();
			void pickAllStars(engineNow).catch((error) => {
				console.error("Picking the All-Stars failed", error);
			});
		}

		checkLotteryRevealLease();
		// Keep kicking the upload drain while anything is queued - it self-retries
		// with backoff, but a persistent tick guarantees a stalled queue can never
		// sit idle (coalesced, so redundant kicks are nearly free).
		if (lastPendingUploads > 0) {
			void getSyncEngine()?.drainOutbox();
		}
		// Keep this device's member doc pointing at the team it currently
		// manages, so targeted notifications keep reaching it after a team switch.
		try {
			// (A league's own server knows whose team is whose, and sends none.)
			const tid = g.get("userTid");
			if (
				typeof tid === "number" &&
				tid !== lastMemberTid &&
				!simmedByServer()
			) {
				lastMemberTid = tid;
				void currentTransport?.registerMember?.(clientId, { tid }).catch(() => {
					// Retry on a later tick.
					lastMemberTid = undefined;
				});
				// A team switch also renames this device when no explicit name is
				// set, since the fallback is the team it manages.
				void refreshSyncLocalName();
			}
			// Only where college is on, so a pro league writes nothing new.
			if (g.get("collegeLevel") && !simmedByServer()) {
				const sid = shownSchoolSid() ?? null;
				if (sid !== lastMemberSid) {
					lastMemberSid = sid;
					void currentTransport
						?.registerMember?.(clientId, { sid })
						.catch(() => {
							lastMemberSid = undefined;
						});
				}
			}
		} catch {
			// g may be mid-reload; try again next tick.
		}
	}, HEALTH_TICK_MS);

	// Watch the shared auto-play schedule so every device shows the same schedule
	// + countdown, and keep a transport handle so the simmer can publish its own.
	currentTransport = transport;
	void roomClockCheck.connected();
	engine.lateNotices.look();
	liveHoldLease = createLiveHoldLease({
		write: (held, fresh, gid) =>
			transport.setLiveHold?.(held, fresh, g.get("userTid"), gid) ??
			Promise.resolve(undefined),
	});
	autoPlayUnsub = transport.subscribeAutoPlay?.((autoPlay) => {
		// Kept here as well as pushed to the UI: the own-game sim gate runs in the
		// worker and needs to know how close the room's scheduled sim is, and the
		// ready-up evaluator whether there is a timer to hand a day stop back to.
		const till = getRoomAutoPlay()?.step?.till;
		setRoomAutoPlay(autoPlay);
		void toUI("updateLocal", [{ mpAutoPlay: autoPlay }]);
		if (autoPlay?.step?.till !== till) {
			// (The ready-up says when it's over.)
			nudgeDraftReady();
		}
	});

	// Watch for a live-sim broadcast. On a follower this navigates into the live
	// game and drives lockstep playback; on the broadcaster its own echo is
	// ignored (handled locally).
	if (keepBroadcast && activeBroadcast) {
		void resumeLiveBroadcast(transport);
	} else {
		activeBroadcast = undefined;
	}
	if (keepFollow && followedBroadcast) {
		syncDebugLog("live:follow-kept-across-reconnect", {
			gid: followedBroadcast.gid,
		});
		if (!followedBroadcast.clock) {
			void beginLiveChat(
				followedBroadcast.gid,
				followedBroadcast.startedAt,
				false,
			);
		}
	} else {
		withdrawOffer();
		followedBroadcast = undefined;
		// (A hold some follow of the last session took goes with it - let go
		// of, not just forgotten with the banner left up.)
		if (followerHold.isHeld()) {
			releaseFollowerHold("session-boundary");
		}
		followerHold.reset();
	}
	roomBroadcastMeta = undefined;
	roomLiveGames = new Map();
	liveGamesKnown = false;
	lastLiveGameMetas = [];
	lastHandledFocus = undefined;
	lastLiveGamesPushed = "";
	lastGoingInPushed = undefined;
	joinFailures.clear();
	// (Delivered in order: each waits for the last, as the one broadcast's did.)
	let liveGamesChain = Promise.resolve();
	liveBroadcastUnsub = transport.subscribeLiveGames?.((metas) => {
		liveGamesChain = liveGamesChain
			.then(() => handleLiveGames(metas, clientId, transport))
			.catch((error) => {
				console.error("Live games update failed", error);
			})
			.then(() => {
				liveGamesKnown = true;
				recheckLiveSpoilers();
			});
	});

	// Draft ready-up: watch everyone's ready state and auto-advance CPU picks
	// once every user team has readied (see draftReady.ts). No-op outside the
	// draft phase.
	setupDraftReady(transport);

	// Schedule-day sim fence: exactly one device per (season, day, games) may
	// sim, no matter what the advisory authority doc says (see simDayFence.ts).
	setupSimDayFence(transport);

	// Free-agency boards: watch everyone's ranked FA lists so the day advance
	// can resolve them (see faBoard.ts). No-op outside free agency.
	setupFaBoard(transport);
	if (simmedByServer()) {
		setupOwnBoards(transport);
	}
	setupLiveChat(transport);
	setupLiveWatchers(transport, clientId);
	setupTriviaScores(transport);
	// The league at a glance, for things that only read (see glance.ts).
	setupGlance(transport, trimmed);

	// Watch for a live lottery reveal (someone running the lottery while
	// everyone watches the picks flip in lockstep).
	followedLotteryReveal = undefined;
	lotteryRevealUnsub = transport.subscribeLotteryReveal?.((meta) => {
		handleLotteryRevealMeta(meta, clientId);
	});

	// Kick off the initial catch-up now, in the background so connect doesn't
	// block on a device that's been away a long time. V2: the single bounded
	// chain walk. V1: the paginated backlog drain (which also starts the live
	// changes subscription once caught up).
	const initialCatchUp = engine.catchUp();
	setMissedGames(createMissedGames(engine, () => getSyncEngine() === engine));

	// Poll to keep draining / pick up anything the real-time subscription hasn't
	// delivered yet (and to start that subscription once the initial drain lands).
	if (catchUpTimer !== undefined) {
		clearInterval(catchUpTimer);
	}
	// Backstop kick for the upload queue. Staleness itself needs no polling any
	// more: the pointer listener delivers, and the head probe asks the cloud when
	// nothing was heard for a while, for a listener which died without saying so.
	catchUpTimer = setInterval(() => {
		renewSimDaySlices();
		void getSyncEngine()?.drainOutbox();
	}, CATCH_UP_INTERVAL_MS);

	// Once this device is level with the room, hold its records and team totals
	// against the games and repair whatever disagrees.
	//
	// This is the pass that heals a league that is ALREADY wrong. A record lost
	// to two devices simming at once (see rebuildSeasonAggregates.ts) stays
	// wrong on every device until something rebuilds it, and the apply-time
	// pass only fires on a device receiving a sim - so a season that went wrong
	// last week would wait for somebody else to play. Running it here means
	// opening the app fixes it.
	//
	// (Noted and published like any change here: nowConnected.)
	void initialCatchUp.then(async (ok) => {
		if (ok) {
			await repairAggregatesFromGames("connect");
			// Level with the room: the glance as this device sees it, where the
			// one there is behind (whoever simmed last runs an older build).
			scheduleGlance("level");
		}
	});

	// Let the UI hide single-player-only chrome (e.g. the multi-team switcher)
	// and clear the "reconnecting" state.
	void toUI("updateLocal", [
		{
			mpSyncActive: true,
			mpSyncReady: engine.isReady(),
			mpSyncReconnecting: false,
		},
	]);
	coarseConnectionChanged();

	return { connected: true, code: trimmed, isHost, clientId };
};

// A copy of a league that isn't online any more is this device's own, to play
// as whichever team it was looking at.
const leavePart = async () => {
	if (!partHere()) {
		return;
	}
	await loadPartHere();
	const userTid = g.get("userTid");
	const userTids = g.get("userTids");
	if (!userTids.includes(userTid)) {
		await league.setGameAttributes({
			userTids: [...userTids, userTid].sort((a, b) => a - b),
		});
	}
	await gameAttributesToUI({
		godMode: g.get("godMode"),
		spectator: g.getRaw("spectator"),
	} as any);
	void toUI("updateLocal", [{ mpPart: undefined, mpOnlyWatches: false }]);
};

type Teardown = {
	clearPersisted?: boolean;
	// Connected again right away: the league stays one that is meant to be (what
	// somebody does meanwhile waits for it).
	reconnecting?: boolean;
	// Reconnecting to the same room: leave a watch in progress as it is (see
	// doConnectSharedLeague).
	keepFollow?: boolean;
	// Reconnecting to the same room: this device's own game being broadcast
	// goes on (see resumeLiveBroadcast).
	keepBroadcast?: boolean;
};

// (All of it at once.)
const tearDownNow = ({ keepFollow, keepBroadcast }: Teardown) => {
	if (catchUpTimer !== undefined) {
		clearInterval(catchUpTimer);
		catchUpTimer = undefined;
	}
	if (healthTimer !== undefined) {
		clearInterval(healthTimer);
		healthTimer = undefined;
	}
	setMissedGames(undefined);
	if (watermarkTrailingTimer !== undefined) {
		clearTimeout(watermarkTrailingTimer);
		watermarkTrailingTimer = undefined;
	}
	lastHealthPushed = undefined;
	lastEditsPausedPushed = undefined;
	autoPlayUnsub?.();
	autoPlayUnsub = undefined;
	clearRoomAutoPlay();
	liveBroadcastUnsub?.();
	liveBroadcastUnsub = undefined;
	lotteryRevealUnsub?.();
	lotteryRevealUnsub = undefined;
	clearTimeout(nextLotteryPick);
	followedLotteryReveal = undefined;
	teardownDraftReady();
	teardownLeagueServer();
	teardownSimDayFence();
	teardownFaBoard();
	teardownOwnBoards();
	teardownLiveChat();
	teardownLiveWatchers();
	teardownTriviaScores();
	teardownGlance();
	// Best-effort: end our own broadcast so we don't leave the room locked.
	// (Unless it goes on after a reconnect; if that never comes, its doc is
	// cleared as left behind - see sweepLiveGames.)
	if (!keepBroadcast) {
		if (activeBroadcast) {
			void endLiveBroadcast();
		}
		activeBroadcast = undefined;
	}
	if (!keepFollow) {
		withdrawOffer();
		followedBroadcast = undefined;
		followedBroadcastPayload = undefined;
		if (followerHold.isHeld()) {
			releaseFollowerHold("session-boundary");
		}
		followerHold.reset();
	}
	roomBroadcastMeta = undefined;
	roomLiveGames = new Map();
	liveGamesKnown = false;
	lastLiveGameMetas = [];
	lastHandledFocus = undefined;
	lastLiveGamesPushed = "";
	lastGoingInPushed = undefined;
	joinFailures.clear();
	setWatchablePill(undefined);
	currentTransport = undefined;
	liveHoldLease = undefined;
	lastPendingUploads = 0;
	void toUI("updateLocal", [
		{
			mpAutoPlay: undefined,
			mpSyncUpload: undefined,
			mpSyncHealthy: false,
			mpEditsPaused: false,
			mpCatchUp: undefined,
			// (A watch or a broadcast kept across a reconnect keeps its page.)
			...(keepFollow || keepBroadcast ? {} : { mpLiveBroadcast: undefined }),
			mpLotteryReveal: undefined,
			mpPendingUploads: 0,
		},
	]);
	// (No league mate's any more: the league's own clock goes on.)
	pushLiveGames();
	const engine = getSyncEngine();
	if (engine) {
		engine.stop();
		setSyncEngine(undefined);
		coarseConnectionChanged();
	}
	// Leave the tracker enabled in dev (the console logger uses it); otherwise
	// turn it back off so single-player has zero overhead. The canary is always
	// disarmed - uncaptured writes are normal outside a synced session.
	changeTracker.setCanary(false);
	if (__NODE_ENV !== "development") {
		changeTracker.disable();
	}
	setApplyGuard(undefined);
	currentCode = undefined;
	connectedLid = undefined;
	// The missed-data heal closes over this session's engine; a torn-down
	// session must not be healable.
	currentHostName = undefined;
	currentCloudReady = false;
};

// What is being changed here is in the queue before the engine that takes it
// goes, and nothing starts meanwhile. (An edit takes a moment: one that takes
// much longer isn't waited for.)
const EDITS_END_MS = 3000;

export const teardownSharedLeague = async ({
	clearPersisted = false,
	reconnecting = false,
	keepFollow = false,
	keepBroadcast = false,
}: Teardown = {}) => {
	const lid = g.get("lid");
	const lidToClear =
		connectedLid ?? (typeof lid === "number" ? lid : undefined);
	const engine = getSyncEngine();
	let done = false;
	const now = () => {
		// (Another that came at the same time may have been first.)
		if (!done && getSyncEngine() === engine) {
			tearDownNow({ keepFollow, keepBroadcast });
		}
		done = true;
	};
	if (engine) {
		await Promise.race([
			landBetweenEdits(async () => {
				now();
			}),
			new Promise<void>((resolve) => {
				setTimeout(resolve, EDITS_END_MS);
			}),
		]);
	}
	now();
	if (clearPersisted) {
		releaseHoldOnLeave();
		await clearPersistedSyncSession(lidToClear);
		await leavePart();
		// An explicit disconnect also drops any bring-your-own-Firestore project,
		// so a later default connect (or push) uses the built-in project. A plain
		// reconnect/league-switch teardown keeps it, since the next connect sets it
		// explicitly anyway.
		setActiveFirebaseConfig(undefined);
	}

	// Explicit disconnect clears the intent, so single-player simming works again.
	if (!reconnecting) {
		syncRequired = false;
	}

	void toUI("updateLocal", [
		{
			mpSyncActive: false,
			mpSyncReady: false,
			mpSyncReconnecting: false,
		},
	]);
	currentHostName = undefined;
	pushAuthorityToUI();

	return { connected: false };
};

export const disconnectSharedLeague = () =>
	teardownSharedLeague({ clearPersisted: true });

// A league with a server of its own that its commissioner has ended: what is
// here is this device's own from now on.
const leagueEnded = async (code: string) => {
	syncDebugLog("connect:league-ended", { code });
	const lid = g.get("lid");
	await teardownSharedLeague({ clearPersisted: true });
	if (lid !== undefined) {
		await toUI("leftOnlineLeague", [lid]);
	}
	logEvent({
		type: "info",
		text: "This league isn't online any more. The copy on this device is yours to play on your own.",
		saveToDb: false,
		persistent: true,
	});
};

// Its server is gone from the room: with the room, or it's only that this
// device can't see it for now.
const lookIfEnded = async (
	engine: SyncEngineV2,
	transport: FirebaseTransport,
) => {
	const code = currentCode;
	const gone = await transport.fetchRoomV2State().then(
		(state) => state === undefined,
		() => false,
	);
	if (gone && code !== undefined && getSyncEngine() === engine) {
		await leagueEnded(code);
	}
};
