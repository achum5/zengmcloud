import "../common/polyfills.ts";
import api from "./api/index.ts";
import * as common from "../common/constants.ts";
import * as core from "./core/index.ts";
import * as db from "./db/index.ts";
import * as util from "./util/index.ts";
import * as random from "../common/random.ts";
import { promiseWorker } from "./util/promiseWorker.ts";
import { listenForHandover } from "./util/handover.ts";
import { changeTracker } from "./db/changeTracker.ts";
import { withPickedPlayers } from "./core/league/pickedPlayers.ts";
import { afterAction } from "./core/sync/afterAction.ts";
import { beginEdit } from "./core/sync/editTurns.ts";
import {
	ALLSTAR_SIM_AUTHORITY_LOCKED,
	isSimAuthorityLockedCall,
} from "./core/sync/actionLabels.ts";
import { isChangesetSuppressedCall } from "./core/sync/skipCapture.ts";
import {
	callInServerLeague,
	inServerLeague,
} from "./core/sync/callInServerLeague.ts";
import {
	joinedMatesGame,
	whyWaitsForLiveGame,
} from "./core/sync/liveGameCalls.ts";
import {
	madeOnItsOwn,
	NO_CONNECTION,
	OPENED_AGAIN,
	showRefusal,
	turnDown,
} from "./core/sync/refusals.ts";
import { whoAsksFor } from "./core/sync/serverCalls.ts";
import {
	decideOwnGameSimCall,
	isOwnGameSimCall,
} from "./core/sync/ownGameSimGate.ts";
import { answerOf } from "../common/notDone.ts";
import { beginAction } from "./util/actionContext.ts";
import { syncDebugLog } from "./core/sync/debugLog.ts";
import { setAfterActionHook } from "./core/sync/afterActionHook.ts";
import {
	setClockGamesSimmedHook,
	setLiveBroadcastStartHook,
} from "./core/sync/liveBroadcastHook.ts";
import { getSyncEngine } from "./core/sync/engineHolder.ts";
import { makeLine, type Place } from "./core/sync/inOrder.ts";
import { waitForCatchUp, waitForConnection } from "./core/sync/catchUpWait.ts";
import { stillSyncOwner } from "./core/sync/instanceOwner.ts";
import { leagueServer, simmedByServer } from "./core/sync/leagueServer.ts";
import { getLeaguePosition } from "./core/sync/leaguePosition.ts";
import {
	beginOwnLiveSimRequest,
	getSimSafety,
	getSyncRequired,
	restoreSyncRequiredFromMeta,
	shareClockGames,
	startLiveBroadcast,
} from "./core/sync/connect.ts";

// Let the game engine trigger a publish when a multi-day (fire-and-forget) sim
// finishes, without a static import cycle from game core into the sync layer.
setAfterActionHook(afterAction);

// Same pattern for starting a live-sim broadcast the instant a live single-game
// sim's play-by-play is ready (a no-op unless connected). The simmer's game
// broadcasts as the room's watch-party; anyone else's own-game live sim
// broadcasts as opt-in - a header pill on every other device.
setLiveBroadcastStartHook((gid, playByPlay) => {
	void startLiveBroadcast(gid, playByPlay);
});
setClockGamesSimmedHook(shareClockGames);
import { registerGlobal } from "../common/registerGlobal.ts";
import { getCopies, getCopy } from "./db/deprecatedConsoleApi.ts";

// Old functions that people used from the console. They are added to the idb object itself so bbgm.idb.league etc. still work, but they are not in the type of idb, so the app can't use them.
Object.assign(db.idb, { getCopies, getCopy });

registerGlobal({
	...common,
	...core,
	...db,
	...util,
	random,
});

if (__NODE_ENV === "development") {
	import("./core/debug/index.ts").then(({ default: debug }) => {
		registerGlobal({ debug });
	});

	// Turn on cloud-sync change tracking so we can watch changesets in the
	// console as we play. Dev only - no effect on production.
	changeTracker.enable();
}

const isCloudTrackedCall = (type: string, name: string): boolean =>
	!isChangesetSuppressedCall(type, name);

// Changed by a person: not one of the reads that go the same way, nor what a
// page or auto play does by itself.
const isSomebodysMove = (type: string, name: string, param: unknown) =>
	!madeOnItsOwn(type, name) && whoAsksFor(type, name, param) !== "here";

// Multiplayer "sim authority" classification lives in core/sync/actionLabels.ts,
// shared with the sync engines (which use it to tell a timeline advance from an
// ordinary edit on the publish path).

// Edits that rewrite shared game-state records (player rows, team-seasons) and so
// would COLLIDE with a sim if made on a stale copy while a sim is in flight. On a
// follower these are refused while the sim authority is advancing, or while this
// device hasn't yet caught up, so a whole-record overwrite can't silently clobber
// the sim's results (or vice versa). draftUser is intentionally excluded - making
// your own on-the-clock pick is expected to happen during the (sim-authority-advanced)
// draft and has its own turn logic.
const SIM_CONFLICT_GATED = new Set([
	"proposeTrade",
	"revertTrade",
	"revertTransaction",
	"acceptContractNegotiation",
	"reSignAll",
	"releasePlayer",
	"reorderRosterDrag",
	"reorderDepthDrag",
	// The rotation plan is read by the sim exactly as the depth chart is.
	"updateRotation",
]);

// API functions should have at most 2 arguments. First argument is passed here from toWorker. If you need to pass multiple variables, use an object/array. Second argument is Conditions.
const handleCallInTurn = async (
	[type, name, param]: any,
	hostID: number | undefined,
	place: Place | undefined,
) => {
	const conditions = {
		hostID,
	};

	// @ts-expect-error
	if (!api[type] || !Object.hasOwn(api[type], name)) {
		throw new Error(
			`API call to nonexistent worker function "${type}.${name}"`,
		);
	}

	// Stamp which action is running so deep side effects (a phase change
	// several calls down) can attribute themselves to the click that caused
	// them. Cleared in a finally: a stale label would blame the wrong action.
	const call = async () => {
		const end = beginAction(`${type}.${name}`);
		try {
			// https://github.com/microsoft/TypeScript/issues/21732
			// @ts-expect-error
			return await api[type][name](param, conditions);
		} finally {
			end();
		}
	};

	// Multiplayer guard. Before any cloud-tracked change, require that this device
	// is ACTUALLY ready to upload to the cloud - not just holding a stale engine
	// object. Timeline advances also require being the person in charge of simming.
	// Blocking here (before the action runs) is what stops a device from mutating
	// locally and diverging when it only looks connected.
	const simAuthorityLocked = isSimAuthorityLockedCall(type, name);
	const cloudTracked = isCloudTrackedCall(type, name);
	const somebodys = isSomebodysMove(type, name, param);
	if (cloudTracked || somebodys) {
		await restoreSyncRequiredFromMeta();
	}
	// The league is meant to be connected and isn't yet (just opened, or its
	// server not heard from): what somebody does then waits for it.
	const { league } = db.idb;
	const connected = () =>
		simmedByServer() && leagueServer() === undefined
			? undefined
			: getSyncEngine();
	if (connected() === undefined && getSyncRequired() && somebodys) {
		await waitForConnection(connected, {
			current: () => getSyncRequired() && db.idb.league === league,
		});
		if (db.idb.league !== league) {
			// (It was for the league that was open.)
			return turnDown(type, name, NO_CONNECTION, conditions);
		}
		// (Another league is about to be opened: this one is still in its room.)
		await restoreSyncRequiredFromMeta();
	}
	if (await inServerLeague()) {
		await place?.turn();
		place?.leave();
		return callInServerLeague([type, name, param], conditions, call);
	}
	const syncEngine = getSyncEngine();
	const syncSessionIntended = syncEngine !== undefined || getSyncRequired();
	const needsConnection = syncSessionIntended && cloudTracked;
	const refuse = (text: string) => turnDown(type, name, text, conditions);

	// Meant to be synced but not connected (reconnecting after a refresh, or
	// offline). Pause so this device can't advance while offline and diverge
	// from everyone else - without a word (the owner, 2026-11-24: "get rid of
	// the disconnect from multiplayer message entirely"): it clears itself, and
	// the header already says it's reconnecting. Only somebody's own move, which
	// waited for the connection above and still can't be made, says that it
	// wasn't.
	const notConnected = () => {
		syncDebugLog("api:guard-refused", { type, name, step: "reconnecting" });
		return somebodys ? refuse(NO_CONNECTION) : undefined;
	};

	// Cheap lag tripwire (only logs when sync debug logging is opted in): any
	// call whose pre-action guard blocked noticeably gets named, so "the UI
	// feels slow" is diagnosable from a console paste instead of guesswork.
	const guardStart = Date.now();

	// Every timeline-advance click leaves a breadcrumb BEFORE any guard runs.
	// A sim click that produces nothing on screen and nothing in the log is
	// undiagnosable; with this, the capture always shows the click happened,
	// and whatever follows (or doesn't) names where it died.
	if (simAuthorityLocked && syncEngine) {
		syncDebugLog("api:sim-call", { type, name });
	}

	if (needsConnection) {
		// Another copy of the game on this device has taken over syncing (see
		// core/sync/instanceOwner.ts): nothing from this one goes to the room.
		if (syncEngine && !(await stillSyncOwner())) {
			syncDebugLog("api:guard-refused", { type, name, step: "owner" });
			return refuse(OPENED_AGAIN);
		}
		if (syncEngine) {
			if (await joinedMatesGame(type, name, param, conditions)) {
				return undefined;
			}

			// One carve-out from who may sim: your OWN team's single game. A
			// one-gid sim is a disjoint slice of the day and simDayClaimPolicy's
			// fence refuses any overlapping claim atomically, so this cannot
			// double-sim a game whatever the UI allows. See
			// core/sync/ownGameSimGate.ts.
			let ownGameSimAllowed = false;
			if (
				simAuthorityLocked &&
				!syncEngine.isAuthority() &&
				isOwnGameSimCall(type, name)
			) {
				const decision = await decideOwnGameSimCall(param);
				ownGameSimAllowed = decision.allow;
				if (!decision.allow) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "own-game",
					});
					return refuse(decision.reason);
				}
			}

			if (
				simAuthorityLocked &&
				!syncEngine.isAuthority() &&
				!ownGameSimAllowed
			) {
				syncDebugLog("api:guard-refused", { type, name, step: "authority" });
				// "You" is the pre-rename placeholder some rooms still have stored;
				// reading it back at another device would say "You is in charge".
				const holderName = syncEngine.getAuthority()?.holderName;
				const holder =
					holderName === undefined || holderName === "You"
						? "Another device"
						: holderName;
				return refuse(
					`${holder} is in charge of simming. Go to Multiplayer to sim here.`,
				);
			}

			const waits = whyWaitsForLiveGame(type, name);
			if (waits !== undefined) {
				syncDebugLog("api:guard-refused", { type, name, step: "live-game" });
				return refuse(waits);
			}

			// A step a league mate's device claimed and is running (a pick, a
			// phase change): not run here alongside it (stepClaim.ts).
			if (syncEngine.stepClaimedElsewhere()) {
				syncDebugLog("api:guard-refused", { type, name, step: "step-claimed" });
				return refuse(
					"A league mate's device is running the next step. Try again when it's done.",
				);
			}

			// Behind the room: a league mate's change is still arriving. It
			// takes a moment, so wait for it rather than turning the tap away
			// (catchUpWait.ts).
			if (
				!syncEngine.isCaughtUp() &&
				!(await waitForCatchUp(syncEngine, {
					current: () =>
						getSyncEngine() === syncEngine && !syncEngine.isTooFarBehind(),
				}))
			) {
				syncDebugLog("api:guard-refused", { type, name, step: "caught-up" });
				return refuse(
					syncEngine.isTooFarBehind()
						? "This device was away for too long to catch up, so this wasn't done. Go to Tools > Multiplayer to get the league again."
						: "Still catching up to the cloud, so this wasn't done. Try again in a moment.",
				);
			}

			// Timeline advances (sims, phase changes, draft advancers) fork the room
			// if they run on a half-dead connection, so they pay for FORCED probes:
			// a fresh ping plus a genuine server round-trip, every time. Ordinary
			// edits don't: their deltas are durable-first (queued in the outbox and
			// guaranteed to upload), so they use the CACHED checks - instant while
			// recent contact is confirmed, probing only once contact goes stale.
			// Forcing both round-trips on every call made every interactive screen
			// (each Trade click, roster toggle, etc.) block on the network for
			// hundreds of ms and feel broken.
			try {
				await syncEngine.ensureReady(simAuthorityLocked);
			} catch (error) {
				syncDebugLog("api:guard-refused", {
					type,
					name,
					step: "ensure-ready",
					error: String(error),
				});
				return refuse(
					`Cloud sync is not ready right now, so this wasn't done. Check your connection and try again.`,
				);
			}

			// NOT forced, even for a timeline advance.
			//
			// Forcing it made every sim wait on a getDocFromServer round-trip, and
			// on a phone that read times out (6s) often enough to be the thing
			// standing between the user and a working Sim button - clicked, waited,
			// nothing, "Not connected to the cloud right now". The connection was
			// fine; one probe was slow.
			//
			// It was inherited from the old protocol, where a half-dead connection
			// could fork a room because a sim was merged from stale state. The chain
			// cannot fork that way: an advance is published as version N+1 by
			// compare-and-set, and one authored on a base the room has moved past is
			// discarded rather than merged. And the check immediately below is a
			// real server read that must reach the head before anything advances -
			// strictly better evidence than "a document was readable a moment ago".
			const live = await syncEngine.verifyConnection();
			if (!live) {
				syncDebugLog("api:guard-refused", { type, name, step: "verify" });
				return refuse(
					`Not connected to the cloud right now, so this wasn't done — it wouldn't reach your league-mates. Check your connection and try again in a moment.`,
				);
			}

			// A timeline advance must run on the room's LATEST state, not on the
			// "seen-relative" caught-up flag checked above. isCaughtUp() is relative to
			// what THIS device has seen, so a silently-stalled changes listener (the
			// socket is live - verifyConnection passes - but the changes onSnapshot has
			// quietly stopped delivering) reports caught-up while game data stops
			// arriving. An advance run then reads a stale whole-record aggregate - most
			// dangerously playoffSeries, a single per-season record rewritten wholesale
			// on every game - and, under record-level last-write-wins, clobbers a result
			// another device just recorded. That's the mid-day simmer-handoff hazard:
			// device B takes over and live-sims ITS game off a playoffSeries that's
			// missing the series win device A just recorded, then publishes the stale
			// record over A's. So, exactly like the draft-advance preflight
			// (core/sync/draftReady.ts), force a real change-log drain to the head here.
			// catchUp() returns true ONLY when this pass reached the head; false means a
			// fetch failed, more pages remain, or another drain is already in flight - in
			// any of those the device isn't provably current, so it doesn't advance:
			// it runs passes until one reaches the head, and only refuses if none has
			// by the end of the wait (catchUpWait.ts). Only timeline advances pay this
			// extra round-trip; ordinary edits are durable-first deltas that can't
			// re-derive shared state from stale reads.
			if (simAuthorityLocked) {
				const drained = await waitForCatchUp(syncEngine, {
					drain: true,
					current: () => getSyncEngine() === syncEngine,
				});
				if (!drained) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "advance-catchup",
						drained,
					});
					return refuse(
						`Still catching up to the cloud, so this wasn't done. Try again in a moment.`,
					);
				}

				// Everything above says the CONNECTION is healthy; none of it says
				// the DEVICE is. A device whose local state was corrupted (parked at
				// a phantom phase by a bad replay) has its watermark at the head and
				// drains clean - and then sims its corruption into the shared log
				// for the whole room. Health is judged against evidence the broken
				// state can't vouch for: a pending repair, or disagreeing with the
				// room's stamped position.
				// A THROW here used to be the one fully-silent death left in the
				// guard (it escaped every toast and log). Treat it as unsafe.
				let safety: Awaited<ReturnType<typeof getSimSafety>>;
				try {
					safety = await getSimSafety();
				} catch (error) {
					safety = {
						safe: false,
						reason: `the sim preflight failed (${
							error instanceof Error ? error.message : String(error)
						}). Try again in a moment.`,
					};
				}
				if (!safety.safe) {
					syncDebugLog("api:guard-refused", {
						type,
						name,
						step: "sim-safety",
						reason: safety.reason,
					});
					return refuse(`This wasn't done: ${safety.reason}`);
				}
			}
		} else if (getSyncRequired()) {
			return notConnected();
		}
	} else if (somebodys && getSyncRequired() && !syncEngine) {
		// (A ready-up, a team's list of free agents: straight to the room.)
		return notConnected();
	}

	await place?.turn();

	// Concurrency gate: refuse a conflict-prone edit while the sim authority is
	// mid-advance (a sim/phase/draft running or still uploading), or while this
	// device hasn't caught up on what's already in the log. Both are windows where
	// acting would author a whole-record write on a stale world and clobber the
	// sim's results (or lose the edit) under last-write-wins. Skipped for the
	// sim authority itself, which is the one doing the advancing.
	// An undo rewrites the same records its action did, so it is gated the same.
	// (Not an undo entry dropped as its message times out: bookkeeping only.)
	if (
		(type === "main" && SIM_CONFLICT_GATED.has(name)) ||
		(type === "undoLog" && name !== "remove")
	) {
		const syncEngine = getSyncEngine();
		// Only behind (a change arrived since the wait above): wait again.
		if (
			syncEngine &&
			!syncEngine.isAuthority() &&
			!syncEngine.isRoomBusy() &&
			!syncEngine.stepClaimedElsewhere() &&
			!syncEngine.isCaughtUp()
		) {
			await waitForCatchUp(syncEngine, {
				current: () => getSyncEngine() === syncEngine,
			});
		}
		if (
			syncEngine &&
			((!syncEngine.isAuthority() &&
				(syncEngine.isRoomBusy() || !syncEngine.isCaughtUp())) ||
				// A step a league mate's device is running (stepClaim.ts).
				syncEngine.stepClaimedElsewhere())
		) {
			return refuse(
				`The league is simming right now, so this wasn't done — it would collide with the sim. Try again in a moment.`,
			);
		}
	}

	const guardMs = Date.now() - guardStart;
	if (guardMs > 100) {
		syncDebugLog("api:guard-slow", { type, name, guardMs });
	}

	// (The connection was started again since it was looked at above.)
	if (needsConnection && getSyncEngine() === undefined) {
		return notConnected();
	}

	// When change tracking is off (normal single-player, non-dev), behave
	// exactly as before - zero overhead. It's turned on in dev (for the console
	// logger) and once a shared-league sync session is connected.
	if (!changeTracker.isEnabled()) {
		place?.leave();
		return call();
	}

	// Bulk/local-only calls (league import, AI trade-offer generation, read-only
	// view fetches) never open a capture window, so on their own they record
	// nothing.
	if (isChangesetSuppressedCall(type, name)) {
		place?.leave();
		return changeTracker.runSuppressed(() => Promise.resolve(call()));
	}

	// A sim-authority-locked advance by the current holder marks the room "busy", so
	// followers hold off on colliding edits until the resulting changeset is
	// published (in afterAction) - after which the caught-up check takes over.
	const syncEngineForBusy = getSyncEngine();
	// All-Star contest steps fire ~once a second and are tiny; lock them to the
	// person in charge of simming without driving the busy lease (it would flicker
	// the follower's "simming" indicator and spam the control doc).
	const marksBusy =
		simAuthorityLocked &&
		!ALLSTAR_SIM_AUTHORITY_LOCKED.has(name) &&
		!!syncEngineForBusy?.isAuthority();
	if (marksBusy) {
		syncEngineForBusy!.markRoomBusy();
		// Held until the last advance under way here ends - a multi-day sim
		// started by this call runs on after it returns (advanceLease.ts).
		syncEngineForBusy!.beginAdvance();
	}

	// Cloud-tracked call: open a capture window for its whole duration, so its
	// writes are recorded even while non-tracked calls (view loads, heartbeats)
	// run concurrently. Fire-and-forget continuations that outlive the call
	// (multi-day sims, autoplay, free agency) keep recording via their own
	// beginSim/endSim brackets.
	// An edit's turn, from here till its changes are queued: no league mate's
	// version is written in the middle of it (editTurns.ts).
	const turn =
		syncEngineForBusy && !simAuthorityLocked ? await beginEdit() : undefined;
	place?.leave();
	if (turn && getSyncEngine() !== syncEngineForBusy) {
		turn.end();
		return notConnected();
	}

	const act = () => Promise.resolve(call());
	return changeTracker
		.runCaptured(simAuthorityLocked ? () => changeTracker.runAdvance(act) : act)
		.then(
			async (value) => {
				if (turn && !turn.done()) {
					// Another edit is still writing: it sends this one's too.
					turn.end();
					return value;
				}
				// Wait for the sync handoff for every cloud-tracked mutation. The local
				// action has already happened; before reporting success, make sure its
				// changeset was either confirmed uploaded or durably retained for retry.
				// Otherwise a plain roster/depth edit can vanish while the connection dot
				// still looks green.
				let synced = false;
				let turnedDown: string | undefined;
				try {
					synced = await afterAction(type, name, {
						onQueued: turn?.end,
						onTurnedDown: (text) => {
							turnedDown = text;
						},
					});
				} finally {
					turn?.end();
					// Released however the handoff went - one that threw used to
					// leave followers held for the rest of the lease.
					if (marksBusy) {
						// Stamp where the league now sits along with the lease release,
						// so followers have a second opinion on how far the room has
						// got - one that doesn't come from their own change log, which
						// is exactly the thing that fails silently when a day goes
						// missing. Not if the advance is only queued, NOT in the cloud:
						// that would announce a day whose data followers cannot fetch,
						// and every one of them would grind recovery against a gap
						// that is not there to download. The outbox drain that finally
						// lands the upload restamps (SyncEngine.doDrain).
						// Nor while the sim it started goes on: that sends its own.
						const position =
							synced && !changeTracker.midway()
								? await getLeaguePosition().catch(() => undefined)
								: undefined;
						syncEngineForBusy!.endAdvance(position);
						// (Reconnected meanwhile: the engine now connected clears it.)
						const current = getSyncEngine();
						if (current && current !== syncEngineForBusy) {
							current.clearRoomBusy(position);
						}
					}
				}
				if (turnedDown !== undefined) {
					// The room had it go to somebody else first, and it was taken
					// back here (core/sync/v2/moves.ts): this call says so instead of
					// yes.
					return turnDown(type, name, turnedDown, conditions) ?? value;
				}
				if (!synced) {
					// Held on purpose while the league is simming is not a failure,
					// and calling it one sends people looking for a connection
					// problem that isn't there.
					const held = getSyncEngine()?.isHeldForSim() ?? false;
					showRefusal(
						{
							type: held ? "info" : "error",
							text: held
								? `The league is simming, so this will go to the room as soon as the sim finishes.`
								: `This change is saved and queued for the cloud — it will upload automatically when the connection recovers.`,
							// (Persistent is red, and stays till it's closed.)
							persistent: !held,
						},
						conditions,
					);
				}
				return value;
			},
			(error) => {
				if (turn) {
					// What an edit that finished meanwhile left for this one to send.
					if (turn.done() && changeTracker.size() > 0) {
						void afterAction(type, name);
					}
					turn.end();
				}
				// What it had done of it (half a draft's picks) is dropped with it: it
				// went up with the next edit. Not under a sim still going on here,
				// whose day is waiting to be sent as well.
				if (
					simAuthorityLocked &&
					changeTracker.size() > 0 &&
					!changeTracker.midway()
				) {
					void afterAction(type, name, { failed: true });
				}
				// The advance threw, so nothing will publish - drop the lease now rather
				// than making followers wait it out. No position: nothing moved.
				if (marksBusy) {
					syncEngineForBusy!.endAdvance();
				}
				// A thrown action used to die silently (the UI never awaits these
				// rejections): no toast, no log, a button that "does nothing". Say
				// what happened in both places, then rethrow.
				if (getSyncEngine()) {
					syncDebugLog("api:call-failed", {
						type,
						name,
						error: String(error),
					});
					showRefusal(
						{
							type: "error",
							text: `That didn't finish: ${
								error instanceof Error ? error.message : String(error)
							}`,
							persistent: true,
						},
						conditions,
						[type, name],
					);
				}
				throw error;
			},
		);
};

// What somebody does is done in the order they did it, whatever each had to wait
// for first (inOrder.ts). Not what advances the league, which holds for minutes.
const joinLine = makeLine();
const handleCall = async (
	message: any,
	hostID: number | undefined,
): Promise<unknown> => {
	const [type, name] = message;
	// Read from their file before anything else: that can take minutes, no part
	// of it holds up anybody else's changes, and a league with a server of its
	// own is sent the players, not the file.
	const param =
		type === "main" && name === "importPlayers"
			? await withPickedPlayers(message[2], { hostID })
			: message[2];
	const place =
		isSomebodysMove(type, name, param) && !isSimAuthorityLockedCall(type, name)
			? joinLine()
			: undefined;
	try {
		return await handleCallInTurn([type, name, param], hostID, place);
	} finally {
		place?.leave();
	}
};

promiseWorker.register(async (message: any, hostID) => {
	// A request to watch one of this device's own games live counts from the
	// click, not from whenever the guard in handleCall finishes its round trips
	// to the cloud - see beginOwnLiveSimRequest.
	if (message?.[0] === "actions" && message?.[1] === "liveGame") {
		const done = beginOwnLiveSimRequest();
		try {
			return await answerOf(() => handleCall(message, hostID));
		} finally {
			done();
		}
	}
	return answerOf(() => handleCall(message, hostID));
});

// (Under a page that is stuck, no other page can reach a shared worker.)
if ("onconnect" in self) {
	listenForHandover({
		path: self.location.pathname,
		name: self.name,
		save: core.league.close,
		shutDown: () => {
			self.close();
		},
	});
}
