import {
	captureChangeset,
	type Changeset,
	type SyncChange,
} from "./changeset.ts";
import { changeTracker } from "../../db/changeTracker.ts";
import { logChangeset } from "./devChangesetLogger.ts";
import { getSyncEngine } from "./engineHolder.ts";
import { getConnectedLid } from "./connect.ts";
import {
	isSingleGameSimActive,
	type AfterActionOptions,
} from "./afterActionHook.ts";
import { beginQueueing } from "./editTurns.ts";
import {
	isRosterSizesLabel,
	isSingleGameSimLabel,
	isTimelineAdvanceLabel,
} from "./actionLabels.ts";
import { buildNotifications, endsDay } from "./notifications.ts";
import { GLANCE_STORES, scheduleGlance } from "./glance.ts";
import {
	holdLiveSimNotifications,
	isLiveSimNotificationHoldActive,
} from "./liveSimNotificationHold.ts";
import { hasDiscord } from "./discordRoom.ts";
import { simmedByServer } from "./leagueServer.ts";
import { shouldTraceSyncLabel, syncDebugLog } from "./debugLog.ts";
import { idb } from "../../db/index.ts";
import { g, local, lock, logEvent, sim } from "../../util/index.ts";
import { allStar } from "../index.ts";
import { isCollegeGid } from "../../../common/college.ts";

// Actions that sim a SINGLE game within a day (Sim one game / live game), as
// opposed to advancing whole days. Their results must still sync, but they must
// never push a phone notification - you deliberately left the rest of the day
// unplayed. (Unless there was none left: the day's end tells its news.) The generic worker wrapper also fires afterAction for these labels
// (and liveGame is fire-and-forget, so it can't rely on the play.ts silent
// hook), so we detect them by label here too, belt-and-suspenders.
const SILENT_SYNC_LABELS = new Set(["actions.simGame", "actions.liveGame"]);

// What this device has told the room about the league it has open (see
// NotificationOpts.told). Lost with the page: at worst something is told twice.
let told: { lid: number | undefined; keys: Set<string> } | undefined;
const toldHere = () => {
	const lid = g.get("lid");
	if (told?.lid !== lid) {
		told = { lid, keys: new Set() };
	}
	return told!.keys;
};

// The games of a run that went up in parts (queueSoFar), for its news at the
// end: undefined while it goes on. (Not the college level's: hundreds a night,
// which leave memory as they are saved.)
let untoldGames: SyncChange[] = [];
const withUntoldGames = (
	changeset: Changeset,
	goesOn: boolean,
): Changeset | undefined => {
	if (goesOn) {
		untoldGames.push(
			...changeset.changes.filter(
				({ store, id }) => store === "games" && !isCollegeGid(Number(id)),
			),
		);
		return;
	}
	if (untoldGames.length === 0) {
		return changeset;
	}
	const changes = [...untoldGames, ...changeset.changes];
	untoldGames = [];
	return { ...changeset, changes };
};

let retryTimeoutID: ReturnType<typeof setTimeout> | undefined;

const scheduleRetry = (type: string, name: string) => {
	if (retryTimeoutID !== undefined) {
		return;
	}

	retryTimeoutID = setTimeout(() => {
		retryTimeoutID = undefined;
		if (getSyncEngine()) {
			void afterAction(type, name);
		}
	}, 5000);
	const nodeTimeout = retryTimeoutID as unknown as
		| { unref?: () => void }
		| undefined;
	if (typeof nodeTimeout?.unref === "function") {
		nodeTimeout.unref();
	}
};

// Runs (fire-and-forget) after each user action that could mutate state. It
// drains the change tracker ONCE and fans the resulting changeset out to both
// the dev console logger and the cloud sync engine (if connected). Must never
// throw - it piggybacks on the action's response and must not affect it.
//
// options.silent: still publishes the changeset (sync stays sound) but skips the
// phone-push notifications. Used for a single-game sim within a day - that
// shouldn't ping anyone, even though its results must still reach other devices.
//
// options.onQueued: called once the action's changes are queued (or there are
// none): the edit's turn is over (editTurns.ts). And options.onTurnedDown, with
// what to tell the GM, if it was a move of players the room had gone to somebody
// else first: it isn't in this league any more (v2/moves.ts).
export const afterAction = async (
	type: string,
	name: string,
	options?: AfterActionOptions & {
		onTurnedDown?: (text: string) => void;
	},
) => {
	const label = `${type}.${name}`;
	if (options?.failed) {
		const engine = getSyncEngine();
		if (engine && !simmedByServer()) {
			await engine.dropUnsent(label);
		}
		return true;
	}
	// What a sim or a phase change under way here has written so far is half a
	// day, or half a new season. It goes up as one, when it says so
	// (afterActionHook.ts), and what this call wrote with it. A call that ended
	// meanwhile - any page the GM opened - used to send what there was: with the
	// app closed before the rest was, the league was left like that for everybody.
	if (changeTracker.midway() && !options?.bySim) {
		options?.onQueued?.();
		if (changeTracker.size() > 0) {
			scheduleRetry(type, name);
		}
		return true;
	}
	let changeset: Awaited<ReturnType<typeof captureChangeset>> | undefined;
	let published = false;
	// What is taken from the tracker here is nowhere until it is queued: nothing
	// in between waits for the connection.
	const turn = await beginQueueing();
	changeTracker.beginQueue();
	let queued = false;
	const onQueued = () => {
		if (!queued) {
			queued = true;
			changeTracker.endQueue();
		}
		turn.end();
		options?.onQueued?.();
	};

	try {
		// Fast path: most actions change nothing.
		const pendingBeforeCapture = changeTracker.size();
		const trace = shouldTraceSyncLabel(label) || pendingBeforeCapture > 0;
		if (trace) {
			syncDebugLog("afterAction:start", {
				label,
				pendingBeforeCapture,
				silentOption: !!options?.silent,
				singleGameSimActive: isSingleGameSimActive(),
				hasEngine: !!getSyncEngine(),
			});
		}
		if (pendingBeforeCapture === 0) {
			if (trace) {
				// Include the tracker's internal state: a sim label with zero pending
				// changes is the signature of a capture wedge (suppression stuck on),
				// and this makes it diagnosable straight from the console.
				syncDebugLog("afterAction:no-pending-changes", {
					label,
					tracker: changeTracker.debugState(),
				});
			}
			return true;
		}

		if (getSyncEngine() && simmedByServer()) {
			// Nobody but its server writes this league (callInServerLeague.ts).
			// What got here is a device's own doing that shouldn't have been.
			const { changes } = await captureChangeset();
			syncDebugLog("afterAction:dropped-server-league", {
				label,
				records: changes.length,
				stores: [...new Set(changes.map(({ store }) => store))],
			});
			return true;
		}

		if (getSyncEngine()) {
			try {
				await allStar.pickWhenNext();
			} catch (error) {
				console.error("Picking the All-Stars failed", error);
			}
		}
		changeset = await captureChangeset();
		if (changeset.changes.length === 0) {
			if (trace) {
				syncDebugLog("afterAction:captured-empty", { label });
			}
			return true;
		}

		// Force silent for the whole single-game-sim window (live sim / "Sim one
		// game"), whatever drains the changeset - a live sim's playback navigation
		// spawns interleaved worker calls that can drain (and would otherwise notify
		// on) the game result before the sim's own silent drain runs.
		const silent =
			!!options?.silent ||
			SILENT_SYNC_LABELS.has(label) ||
			isSingleGameSimActive();

		if (__NODE_ENV === "development") {
			logChangeset(label, changeset);
		}
		if (trace) {
			syncDebugLog("afterAction:captured", {
				label,
				records: changeset.changes.length,
				silent,
				hasEngine: !!getSyncEngine(),
			});
		}

		// Never publish changes captured from a league OTHER than the one this
		// session is connected for (a session that outlived a league switch).
		// Those changes belong to no room - publishing them would write another
		// file's records into the shared log and corrupt it for everyone.
		const connectedLid = getConnectedLid();
		const wrongLeague =
			connectedLid !== undefined && g.get("lid") !== connectedLid;
		if (wrongLeague) {
			console.error(
				`[sync] Dropped changeset from "${label}": the loaded league is not the connected room's league.`,
			);
			syncDebugLog("afterAction:dropped-wrong-league", {
				label,
				connectedLid,
				currentLid: g.get("lid"),
			});
		}

		const engine = wrongLeague ? undefined : getSyncEngine();
		let outcome: "confirmed" | "queued" = "confirmed";
		if (engine) {
			// Build the pushes NOW (the changeset is in hand and the DB reflects the
			// action), but they are handed to the engine rather than sent: a push
			// announces "the room can see this", so it must fire only when the
			// changeset is CONFIRMED in the log - immediately on a healthy
			// connection, or on whatever later drain finally lands a queued upload,
			// even a next-launch one. Sending on "queued" produced phones that knew
			// the score of a game the room never received, because the simmer
			// backgrounded the app before the upload finished.
			//
			// Silence during a LIVE sim is a delay, not a cancellation: the room
			// still wants the score, just not while this device is watching the
			// game it belongs to. Build them anyway and hold them; onLiveSimOver
			// sends them. (Which is the difference between a watched game and
			// "Sim one game" - the latter has no playback to wait for, so it is
			// silent outright, as before.)
			let notifications: Awaited<ReturnType<typeof buildNotifications>> = [];
			const holdForLiveSim = silent && isLiveSimNotificationHoldActive();
			// A single game that was the last of its day ends the day, and the
			// day's news is told however it ended.
			// (A run's games are told together, when it is over.)
			const games = withUntoldGames(changeset, options?.goesOn === true);
			if (games && (!silent || holdForLiveSim || endsDay(changeset))) {
				try {
					const built = await buildNotifications(label, games, {
						isHost: engine.getIsHost(),
						authorName: engine.localName,
						memberSchools: () => engine.readMemberSchools(),
						told: toldHere(),
						discord: hasDiscord(),
					});
					if (holdForLiveSim) {
						holdLiveSimNotifications(built);
						if (trace) {
							syncDebugLog("afterAction:notifications-held-for-live-sim", {
								label,
								count: built.length,
							});
						}
					} else {
						notifications = built;
					}
				} catch (error) {
					console.error("[sync] Failed to build notifications", error);
				}
			}
			// Hand the changeset to the sync layer. onLocalChangeset persists it to
			// the durable outbox BEFORE any network attempt, so once it returns
			// (confirmed OR queued) the delta can no longer be lost - only delayed.
			// It throws ONLY if the delta could not be made durable, in which case
			// the outer catch restores the pending changes and schedules a retry.
			// Whatever drained a single game's result, publish it AS a single game.
			// A live sim's playback navigation spawns interleaved worker calls, and
			// the one that happens to drain the game changeset stamps its own label
			// on it - which is fine for silence (forced above) but not for the
			// engine's staleness rule, which reads the label to decide whether a
			// lost race means "rebase" or "discard" (see isTimelineAdvanceLabel),
			// and for the fence re-validation of a queued result, which has to be
			// able to recognise the entry as a fenced game at all.
			// And the same for a whole day (or more) being simmed: an edit made
			// meanwhile - a lock toggled, a lineup set - drains the day so far
			// with it, and published under the edit's label a lost race would
			// rebase that day onto a world it no longer matches, instead of
			// discarding it as the stale advance it is.
			const advance = changeTracker.advanceLabel();
			// (Not the rosters put right for the next game while the last one's
			// window is still open: its own drain took all of that one.)
			const publishLabel = isRosterSizesLabel(label)
				? label
				: isSingleGameSimActive() && !isSingleGameSimLabel(label)
					? "playMenu.simGame"
					: advance !== undefined && !isTimelineAdvanceLabel(label)
						? advance
						: label;
			try {
				if (trace) {
					syncDebugLog("afterAction:publish-start", {
						label,
						publishLabel,
						records: changeset.changes.length,
					});
				}
				const result = await engine.onLocalChangeset(
					changeset,
					publishLabel,
					notifications,
					{
						onQueued,
						takeBack: turn.takeBack,
						asked: options?.onTurnedDown !== undefined,
					},
				);
				published = true;
				onQueued();
				if (typeof result === "object") {
					if (options?.onTurnedDown) {
						options.onTurnedDown(result.turnedDown);
					} else if (!isRosterSizesLabel(label)) {
						// (A sim's: whoever asked for it isn't waiting for an answer.)
						logEvent({
							type: "error",
							text: result.turnedDown,
							saveToDb: false,
							persistent: true,
						});
					}
				} else {
					outcome = result;
				}
				if (trace) {
					syncDebugLog(
						outcome === "confirmed"
							? "afterAction:publish-confirmed"
							: "afterAction:publish-queued-durably",
						{
							label,
							records: changeset.changes.length,
						},
					);
				}
			} catch (error) {
				console.error(
					`[sync] Could not durably queue "${label}" (${changeset.changes.length} records) - restoring it for retry.`,
					error,
				);
				throw error;
			}

			// Make the just-published change durable locally right away. Until the
			// next periodic flush (every few seconds) it lives ONLY in the in-memory
			// cache. If the app is killed before that flush - e.g. iOS backgrounding
			// the PWA moments after a trade - the change is lost locally even though
			// it reached the cloud, because a device skips re-applying its OWN entries
			// on catch-up (its clientId matches, so the cloud copy can't restore it).
			// Flushing now closes that window - and for a sim or a phase change it is
			// THE save: nothing of it could be saved before it was queued
			// (Cache.savesWait). Skip while a local sim / phase change / autoplay is
			// running: those batch their own flushes for speed and persist as they go,
			// so an extra flush here would just fight that batching.
			if (published) {
				try {
					if (
						!sim.isActive() &&
						!lock.get("newPhase") &&
						!local.autoPlayUntil
					) {
						await idb.cache.flush();
						await engine.saveTaken?.();
						await idb.cache.fillHeldBack();
					}
				} catch {
					// Best-effort durability; the periodic flush still catches up.
				}
			}

			// The league at a glance, rewritten by the device that changed what
			// it shows (see glance.ts).
			if (changeset.changes.some((change) => GLANCE_STORES.has(change.store))) {
				scheduleGlance();
			}
		} else {
			// No cloud target, so there is nothing to retry.
			published = true;
			if (trace) {
				syncDebugLog("afterAction:no-engine", {
					label,
					records: changeset.changes.length,
				});
			}
		}
		// false ⇒ the change is safely queued but hasn't reached the cloud yet;
		// the caller may tell the user it will upload automatically.
		return outcome === "confirmed";
	} catch (error) {
		if (changeset && !published && !queued) {
			changeTracker.restore();
			syncDebugLog("afterAction:publish-failed-restored-for-retry", {
				label,
				records: changeset.changes.length,
				// (Spelled out: an IndexedDB refusal is a DOMException, logged
				// as {} - the owner's 2026-11-30 capture.)
				error:
					error instanceof Error || error instanceof DOMException
						? `${error.name}: ${error.message}`
						: error,
			});
			scheduleRetry(type, name);
			return false;
		}

		if (changeTracker.size() > 0) {
			syncDebugLog("afterAction:capture-failed", {
				label,
				error: String(error),
			});
			scheduleRetry(type, name);
			return false;
		}

		// Sync/logging must never affect gameplay.
		return true;
	} finally {
		onQueued();
	}
};
